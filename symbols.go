package mt5

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strings"
)

const (
	cmdSymbolDirectory  = 6
	cmdSymbolSpec       = 18
	symbolDirectorySize = 526
	symbolSpecSize      = 3068
	groupSymbolSize     = 628
	fillFlagFOK         = 1
	fillFlagIOC         = 2
	orderFlagMarket     = 1

	// Group-symbol records are packed. The 8-byte volume_limit at 360
	// precedes the flags; the following doubles have no alignment padding.
	groupMarginFlags       = 368
	groupMarginInitial     = groupMarginFlags + 4
	groupMarginMaintenance = groupMarginInitial + 8
	groupInitialRates      = groupMarginMaintenance + 8
	groupMaintenanceRates  = groupInitialRates + 8*8
	groupMarginHedged      = groupMaintenanceRates + 8*8 + 8 // after liquidity rate
	groupSwapMode          = groupMarginHedged + 16          // after hedged and currency margin rates
	groupSwapLong          = groupSwapMode + 4
	groupSwapShort         = groupSwapLong + 8
	groupSwapDay           = groupSwapShort + 8
	groupSwapRates         = groupSwapDay + 12 // after rollover day and two permissions fields
)

type symbolSpec = SymbolInfo

type SymbolInfo struct {
	profitDigits, tradeFlags uint32
	margin                   marginSpec
	spreadAdjustment         int32
	spreadBalance            int32
	fillFlags                uint32
	orderFlags               uint32
	Symbol                   string      `json:"symbol"`
	ID                       uint32      `json:"symbol_id"`
	Description              string      `json:"description"`
	Path                     string      `json:"path"`
	Digits                   uint32      `json:"digits"`
	Point                    float64     `json:"point"`
	TickSize                 float64     `json:"tick_size"`
	ContractSize             float64     `json:"contract_size"`
	BaseCurrency             string      `json:"currency_base"`
	ProfitCurrency           string      `json:"currency_profit"`
	MarginCurrency           string      `json:"currency_margin"`
	TradeMode                string      `json:"trade_mode"`
	ExecutionMode            string      `json:"execution_mode"`
	MarketFillPolicies       []string    `json:"market_fill_policies"`
	SwapType                 string      `json:"swap_type,omitempty"`
	SwapLong                 float64     `json:"swap_long"`
	SwapShort                float64     `json:"swap_short"`
	ThreeDaysSwap            string      `json:"three_days_swap,omitempty"`
	SwapRates                []float64   `json:"swap_rates,omitempty"`
	StopsLevel               int32       `json:"stops_level_points"`
	MinLots                  json.Number `json:"min_lots"`
	MaxLots                  json.Number `json:"max_lots"`
	LotStep                  json.Number `json:"lot_step"`
	AccountTradeDisabled     bool        `json:"account_trade_disabled"`
	AccountReadOnly          bool        `json:"account_read_only"`
	InvestorLogin            bool        `json:"investor_login"`
}

func (s symbolSpec) marketFillPolicies() []string {
	policies := []string{}
	if s.orderFlags&orderFlagMarket == 0 || s.TradeMode == "disabled" {
		return policies
	}
	switch s.ExecutionMode {
	case "instant", "request":
		return []string{"FOK", "IOC", "RETURN"}
	case "market", "exchange":
		if s.fillFlags&fillFlagFOK != 0 {
			policies = append(policies, "FOK")
		}
		if s.fillFlags&fillFlagIOC != 0 {
			policies = append(policies, "IOC")
		}
		if s.ExecutionMode == "exchange" {
			policies = append(policies, "RETURN")
		}
	}
	return policies
}

func symbolDirectoryCount(body []byte) (int, error) {
	if len(body) < 4 {
		return 0, fmt.Errorf("缺少品种目录记录数")
	}
	count := little.Uint32(body)
	size := uint64(count) * symbolDirectorySize
	// Real41 appends a 16-byte directory signature after the last record.
	if n := uint64(len(body) - 4); n != size && n != size+16 {
		return 0, fmt.Errorf("品种目录长度异常 (%d 字节)", len(body))
	}
	return int(count), nil
}

func findSymbol(body []byte, name string) (string, uint32, error) {
	count, err := symbolDirectoryCount(body)
	if err != nil {
		return "", 0, err
	}
	var similar []string
	upperName := strings.ToUpper(name)
	for i := 0; i < count; i++ {
		off := 4 + i*symbolDirectorySize
		row := body[off : off+symbolDirectorySize]
		symbol := accountText(row[:64])
		if strings.EqualFold(name, symbol) {
			return symbol, little.Uint32(row[196:]), nil
		}
		if len(similar) < 10 && strings.Contains(strings.ToUpper(symbol), upperName) {
			similar = append(similar, symbol)
		}
	}
	if len(similar) > 0 {
		return "", 0, directoryLookupError{fmt.Errorf("未找到品种 %q；目录中相近的名称为 %s", name, strings.Join(similar, ", "))}
	}
	return "", 0, directoryLookupError{fmt.Errorf("当前服务器的 %d 个品种中没有 %q", count, name)}
}

// MT5 masks match the full symbol path. '*' also spans path separators.
func matchesSymbolPath(mask, path string) bool {
	matched := false
	for _, pattern := range strings.Split(mask, ",") {
		pattern = strings.TrimSpace(pattern)
		negative := strings.HasPrefix(pattern, "!")
		pattern = strings.TrimPrefix(pattern, "!")
		if pattern == "" {
			continue
		}
		expression := "^" + strings.ReplaceAll(regexp.QuoteMeta(pattern), `\*`, ".*") + "$"
		if regexp.MustCompile(expression).MatchString(path) {
			if negative {
				return false
			}
			matched = true
		}
	}
	return matched
}

func parseSymbolSpec(body, account []byte, name string, id uint32) (symbolSpec, error) {
	if len(body) != 4+symbolSpecSize || little.Uint32(body) != 1 {
		return symbolSpec{}, fmt.Errorf("%s 的品种规格记录数或长度异常 (%d 字节)", name, len(body))
	}
	rec := body[4:]
	return parseSymbolRecord(rec, account, name, id)
}

func parseSymbolRecord(rec, account []byte, name string, id uint32) (symbolSpec, error) {
	if accountText(rec[:64]) != name || little.Uint32(rec[1412:]) != id {
		return symbolSpec{}, fmt.Errorf("品种规格回包与请求的 %s (ID %d) 不匹配", name, id)
	}
	if len(account) < 816 {
		return symbolSpec{}, fmt.Errorf("账户分组回包不完整")
	}
	base := rec[1536:2164]
	path := accountText(base[:256])
	margin := marginSpec{mode: little.Uint32(rec[1468:]), tickValue: moneyAt(rec, 1440)}
	for i := range margin.initialRate {
		margin.initialRate[i] = moneyAt(base, groupInitialRates+8*i)
		margin.maintenanceRate[i] = moneyAt(base, groupMaintenanceRates+8*i)
	}
	var override []byte
	var swapRates [7]float64 // Sunday first
	for i := range swapRates {
		swapRates[i] = moneyAt(base, groupSwapRates+8*i)
	}
	if len(account) > 816 {
		if len(account) < 820 {
			return symbolSpec{}, fmt.Errorf("缺少账户品种覆盖规则数")
		}
		n := little.Uint32(account[816:])
		if uint64(n)*groupSymbolSize > uint64(len(account)-820) {
			return symbolSpec{}, fmt.Errorf("账户品种覆盖规则不完整")
		}
		for i := 0; i < int(n); i++ {
			start := 820 + i*groupSymbolSize
			rule := account[start : start+groupSymbolSize]
			if matchesSymbolPath(accountText(rule[:256]), path) {
				override = rule
				for j := range swapRates {
					if v := moneyAt(rule, groupSwapRates+8*j); v != math.MaxFloat64 {
						swapRates[j] = v
					}
				}
				// Each matching group updates individual array entries. An
				// inherited entry retains the last explicitly supplied rate.
				for j := range margin.initialRate {
					if rate := moneyAt(rule, groupInitialRates+8*j); rate != math.MaxFloat64 {
						margin.initialRate[j] = rate
					}
					if rate := moneyAt(rule, groupMaintenanceRates+8*j); rate != math.MaxFloat64 {
						margin.maintenanceRate[j] = rate
					}
				}
			}
		}
	}
	// The terminal reapplies each matching rule to the base specification.
	// Sentinels (and zero for lot fields) inherit the base value.
	u32 := func(off int, inherit uint32) uint32 {
		if override != nil {
			if v := little.Uint32(override[off:]); v != inherit {
				return v
			}
		}
		return little.Uint32(base[off:])
	}
	lots := func(off int) json.Number {
		if override != nil {
			if v := little.Uint64(override[off:]); v != 0 && v != math.MaxUint64 {
				return volumeLots(v)
			}
		}
		return volumeLots(little.Uint64(base[off:]))
	}
	rights := little.Uint32(account[1:])
	spec := symbolSpec{
		profitDigits: little.Uint32(rec[1376:]), tradeFlags: little.Uint32(rec[1428:]),
		spreadAdjustment: int32(u32(256, math.MaxInt32)), spreadBalance: int32(u32(260, math.MaxInt32)),
		fillFlags: u32(280, math.MaxUint32), orderFlags: u32(288, math.MaxUint32),
		Symbol: name, ID: id, Description: accountText(rec[96:224]), Path: path,
		BaseCurrency: accountText(rec[1276:1308]), ProfitCurrency: accountText(rec[1308:1340]), MarginCurrency: accountText(rec[1340:1372]),
		Digits: little.Uint32(rec[1392:]), Point: moneyAt(rec, 1396), TickSize: moneyAt(rec, 1448), ContractSize: moneyAt(rec, 1456),
		TradeMode:     enumLabel(u32(264, math.MaxUint32), "disabled", "long_only", "short_only", "close_only", "full"),
		ExecutionMode: enumLabel(u32(276, math.MaxUint32), "request", "instant", "market", "exchange"),
		StopsLevel:    int32(u32(268, math.MaxInt32)), MinLots: lots(336), MaxLots: lots(344), LotStep: lots(352),
		AccountTradeDisabled: rights&4 != 0, AccountReadOnly: rights&512 != 0, InvestorLogin: rights&8 != 0,
	}
	spec.MarketFillPolicies = spec.marketFillPolicies()
	value := func(off int) float64 {
		if override != nil && moneyAt(override, off) != math.MaxFloat64 {
			return moneyAt(override, off)
		}
		return moneyAt(base, off)
	}
	margin.flags = u32(groupMarginFlags, math.MaxUint32)
	margin.initial = value(groupMarginInitial)
	margin.maintenance = value(groupMarginMaintenance)
	margin.hedged = value(groupMarginHedged)
	spec.margin = margin
	mode := u32(groupSwapMode, math.MaxUint32)
	modes := [...]string{"SwapNone", "InPoints", "BaseCurrency", "MarginCurrency", "Currency", "PercCurPrice", "PercOpenPrice", "PointClosePrice", "PointBidPrice", "ProfitCurrency"}
	long, short := value(groupSwapLong), value(groupSwapShort)
	if mode == 0 {
		spec.SwapType = modes[0]
	} else if mode < uint32(len(modes)) && validSwapValue(long) && validSwapValue(short) {
		spec.SwapType, spec.SwapLong, spec.SwapShort = modes[mode], long, short
	}
	if spec.SwapType != "" {
		days := [...]string{"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Disabled"}
		if day := u32(groupSwapDay, math.MaxInt32); day < uint32(len(days)) {
			spec.ThreeDaysSwap = days[day]
		}
		spec.SwapRates = swapRates[:]
		for _, rate := range swapRates {
			if !validSwapValue(rate) || rate < 0 {
				spec.SwapRates = nil
				break
			}
		}
	}
	return spec, nil
}

func validSwapValue(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v != math.MaxFloat64
}

func (s *accountSession) symbolInfo(ctx context.Context, query string) (symbolSpec, error) {
	// Command 6 returns the uncompressed directory; large brokers exceed
	// the login handshake's 1 MiB read limit.
	if s.mux == nil {
		s.conn.SetReadLimit(16 << 20)
		defer s.conn.SetReadLimit(1 << 20)
	}
	var name string
	var id uint32
	err := s.withSymbolDirectory(ctx, func(directory []byte) error {
		var err error
		name, id, err = findSymbol(directory, query)
		return err
	})
	if err != nil {
		return symbolSpec{}, fmt.Errorf("查询品种目录: %w", err)
	}
	body, err := s.request(ctx, cmdSymbolSpec, symbolIDsPayload([]uint32{id}))
	if err != nil {
		return symbolSpec{}, fmt.Errorf("查询 %s 交易规格: %w", name, err)
	}
	account, err := s.snapshotRequest(ctx, cmdAccount)
	if err != nil {
		return symbolSpec{}, fmt.Errorf("查询账户品种覆盖规则: %w", err)
	}
	return parseSymbolSpec(body, account, name, id)
}

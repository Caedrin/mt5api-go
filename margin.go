package mt5

import (
	"context"
	"fmt"
	"math"
	"sort"
)

type marginSpec struct {
	mode, flags                             uint32
	initial, maintenance, hedged, tickValue float64
	initialRate, maintenanceRate            [8]float64
	spreadRules                             bool
}

type marginOrder struct {
	symbol                    string
	kind                      uint32
	units, positionID         uint64
	price, rate, contractSize float64
}

type funds struct {
	equity, used, free, level float64
	equityKnown               bool
}

func symbolIDsPayload(ids []uint32) []byte {
	data := make([]byte, 4+4*len(ids))
	little.PutUint32(data, uint32(len(ids)))
	for i, id := range ids {
		little.PutUint32(data[4+4*i:], id)
	}
	return data
}

func (p exposure) symbols() map[string]symbolSpec {
	specs := make(map[string]symbolSpec)
	for _, pos := range p.Positions {
		specs[pos.Symbol] = symbolSpec{}
	}
	for _, order := range p.pending {
		specs[order.symbol] = symbolSpec{}
	}
	return specs
}

func (s *accountSession) fundsSpecs(ctx context.Context, p exposure, account []byte, mode uint32) (map[string]symbolSpec, error) {
	specs := p.symbols()
	if len(specs) == 0 {
		return specs, nil
	}
	s.conn.SetReadLimit(16 << 20)
	defer s.conn.SetReadLimit(1 << 20)
	err := s.withSymbolDirectory(ctx, func(directory []byte) error {
		return s.loadFundSymbols(ctx, specs, directory, account, mode == 0)
	})
	return specs, err
}

func (s *accountSession) loadFundSymbols(ctx context.Context, specs map[string]symbolSpec, directory, account []byte, checkSpreads bool) error {
	ids := make([]uint32, 0, len(specs))
	names := make(map[uint32]string, len(specs))
	for query := range specs {
		name, id, err := findSymbol(directory, query)
		if err != nil {
			return err
		}
		if name != query {
			return fmt.Errorf("品种名称不匹配 %q / %q", query, name)
		}
		ids = append(ids, id)
		names[id] = name
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	payload := symbolIDsPayload(ids)
	body, err := s.request(ctx, cmdSymbolSpec, payload)
	if err != nil {
		return fmt.Errorf("查询保证金品种规格: %w", err)
	}
	if len(body) != 4+len(ids)*symbolSpecSize || int(little.Uint32(body)) != len(ids) {
		return fmt.Errorf("保证金品种规格回包不完整")
	}
	for off := 4; off < len(body); off += symbolSpecSize {
		r := body[off : off+symbolSpecSize]
		id := little.Uint32(r[1412:])
		name, ok := names[id]
		if !ok {
			return fmt.Errorf("品种规格包含重复或未知 ID %d", id)
		}
		delete(names, id)
		spec, err := parseSymbolRecord(r, account, name, id)
		if err != nil {
			return err
		}
		specs[name] = spec
	}
	// Retail netting can discount margin across spread legs. Verify that
	// no spread rules apply before adding margins for different symbols.
	if checkSpreads && len(ids) > 1 {
		body, err := s.request(ctx, cmdMarginSpreads, payload)
		if err != nil {
			return fmt.Errorf("查询跨品种保证金规则: %w", err)
		}
		for len(body) > 0 {
			if len(body) < 8 {
				return fmt.Errorf("跨品种保证金规则头不完整")
			}
			if little.Uint32(body[4:]) != 0 {
				for name, spec := range specs {
					spec.margin.spreadRules = true
					specs[name] = spec
				}
				break
			}
			body = body[8:]
		}
	}
	return nil
}

// The first zero extension word is the flags field (see writeAccountJSON).
// Leverage tiers can combine several symbols, so a static per-symbol margin
// would be misleading when a matching rule is active.
func leveragePaths(account []byte) ([]string, error) {
	if len(account) <= 816 {
		return nil, nil
	}
	tail := account[816:]
	if len(tail) < 4 {
		return nil, fmt.Errorf("账户扩展不完整")
	}
	if n := uint64(little.Uint32(tail)); n != 0 {
		end := 4 + n*groupSymbolSize
		if end > uint64(len(tail)) {
			return nil, fmt.Errorf("账户品种覆盖规则不完整")
		}
		tail = tail[end:]
	}
	if len(tail) == 0 || len(tail) == 4 || len(tail) == 8 || len(tail) == 16 {
		return nil, nil
	}
	if len(tail) < 20 {
		return nil, fmt.Errorf("账户杠杆规则头不完整")
	}
	count := little.Uint32(tail[16:])
	tail = tail[20:]
	var paths []string
	for i := uint32(0); i < count; i++ {
		if len(tail) < 300 {
			return nil, fmt.Errorf("杠杆规则 %d 不完整", i)
		}
		bands := uint64(little.Uint32(tail[296:]))
		end := 300 + bands*32
		if end > uint64(len(tail)) {
			return nil, fmt.Errorf("杠杆规则 %d 的阶梯不完整", i)
		}
		if bands > 0 {
			paths = append(paths, accountText(tail[:256]))
		}
		tail = tail[end:]
	}
	return paths, nil
}

func validMargin(v float64) bool {
	return v >= 0 && v < math.MaxFloat64
}

func (a accountInfo) rounded(v float64) float64 {
	scale := math.Pow10(int(a.Digits))
	return math.Round(v*scale) / scale
}

type marginLeg struct {
	units       uint64
	price, rate float64 // volume-weighted sums until averaged
}

func (leg *marginLeg) add(units uint64, price, rate float64) error {
	if units > math.MaxUint64-leg.units || !validMargin(rate) || !validMargin(price) {
		return fmt.Errorf("手数、价格或保证金汇率无效")
	}
	leg.units += units
	leg.price += price * float64(units)
	leg.rate += rate * float64(units)
	return nil
}

type symbolBook struct {
	positions           [2]marginLeg
	orders              [8]marginLeg
	netOrderMargin      [2]float64
	netOrderUnits       [2]float64
	netPositionContract float64
}

// baseMargin is denominated in the symbol's margin currency. Conversion
// and the broker's buy/sell rate are applied by charge.
func (s symbolSpec) baseMargin(a accountInfo, lots, price float64, initial, covered bool, contract float64) (float64, error) {
	m := s.margin
	fixed := m.initial
	if !initial && m.maintenance != 0 {
		fixed = m.maintenance
	}
	if !validMargin(fixed) || !validMargin(s.ContractSize) || s.ContractSize == 0 || !validMargin(contract) || contract == 0 {
		return 0, fmt.Errorf("每手保证金或合约大小无效")
	}
	if covered {
		if !validMargin(m.hedged) {
			return 0, fmt.Errorf("锁仓保证金无效")
		}
		if fixed != 0 {
			fixed = m.hedged
		}
		contract = m.hedged
	} else if a.MarginMode == 0 {
		lots *= contract / s.ContractSize
		contract = s.ContractSize
	}
	value := lots * contract
	switch m.mode {
	case 0, 5: // Forex, Forex without leverage
	case 1, 33: // futures
		value = lots * fixed
	case 2, 3, 4, 32, 35, 36, 38: // CFDs, stocks and options
		if fixed == 0 && value != 0 {
			if price <= 0 {
				return 0, fmt.Errorf("缺少保证金计价价格")
			}
			value *= price
			if m.mode == 3 {
				if s.TickSize <= 0 || m.tickValue <= 0 {
					return 0, fmt.Errorf("指数 CFD 缺少每跳价格或价值")
				}
				value *= m.tickValue / s.TickSize
			}
		}
	default:
		return 0, fmt.Errorf("暂不支持品种计算模式 %d", m.mode)
	}
	if fixed > 0 {
		value = lots * fixed
	}
	if m.mode == 0 || m.mode == 4 {
		if a.Leverage == 0 {
			return 0, fmt.Errorf("账户杠杆为零")
		}
		value /= float64(a.Leverage)
	}
	return value, nil
}

func (m marginSpec) sideRate(kind int, initial bool) float64 {
	if !initial && m.maintenanceRate[kind] != 0 {
		return m.maintenanceRate[kind]
	}
	return m.initialRate[kind]
}

func (s symbolSpec) charge(a accountInfo, units uint64, price, fx, rate float64, initial, covered bool, contract float64) (float64, error) {
	if units == 0 || rate == 0 {
		return 0, nil
	}
	if !validMargin(rate) {
		return 0, fmt.Errorf("品种保证金率无效")
	}
	base, err := s.baseMargin(a, float64(units)/1e8, price, initial, covered, contract)
	if err != nil || base == 0 {
		return 0, err
	}
	if fx <= 0 {
		return 0, fmt.Errorf("缺少 %s 到 %s 的快照保证金汇率", s.MarginCurrency, a.Currency)
	}
	value := base * fx * rate
	if !validMargin(value) {
		return 0, fmt.Errorf("保证金计算溢出")
	}
	return value, nil
}

func (b *symbolBook) addOrder(a accountInfo, s symbolSpec, o marginOrder) error {
	if o.units == 0 || o.kind == 8 || (a.MarginMode == 2 && o.kind < 2 && o.positionID != 0) {
		return nil
	}
	if o.kind >= 8 {
		return fmt.Errorf("未知挂单类型 %d", o.kind)
	}
	rate := s.margin.initialRate[o.kind]
	if rate == 0 {
		return nil
	}
	if a.MarginMode == 2 && o.kind < 2 && s.margin.flags&4 == 0 {
		return fmt.Errorf("有正在执行的市价单，请刷新快照")
	}
	fx := o.rate
	if fx == 0 && s.MarginCurrency == a.Currency {
		fx = 1
	}
	if fx <= 0 {
		return fmt.Errorf("挂单缺少 %s 到 %s 的保证金汇率", s.MarginCurrency, a.Currency)
	}
	if a.MarginMode == 2 {
		return b.orders[o.kind].add(o.units, o.price, fx)
	}
	value, err := s.charge(a, o.units, o.price, fx, rate, true, false, o.contractSize)
	if err != nil {
		return err
	}
	side := o.kind % 2
	b.netOrderMargin[side] = a.rounded(b.netOrderMargin[side] + value)
	b.netOrderUnits[side] += float64(o.units)
	return nil
}

func (b symbolBook) margin(a accountInfo, s symbolSpec) (float64, error) {
	legs := b.positions
	contract := s.ContractSize
	if a.MarginMode == 0 && (legs[0].units != 0 || legs[1].units != 0) {
		contract = b.netPositionContract
	}
	var positions, orders [2]float64
	largeLeg := s.margin.flags&4 != 0
	for side, leg := range legs {
		if leg.units == 0 {
			continue
		}
		units := leg.units
		if a.MarginMode == 2 && !largeLeg {
			units -= min(units, legs[1-side].units)
		}
		n := float64(leg.units)
		value, err := s.charge(a, units, leg.price/n, leg.rate/n, s.margin.sideRate(side, false), false, false, contract)
		if err != nil {
			return 0, err
		}
		positions[side] = value
	}
	if a.MarginMode == 0 {
		for side := range legs {
			other := 1 - side
			positions[side] = a.rounded(positions[side]) + b.netOrderMargin[side]
			if b.netOrderUnits[side] > 0 {
				positions[side] -= a.rounded(b.netOrderMargin[side] * float64(legs[other].units) / b.netOrderUnits[side])
			}
		}
		return max(positions[0], positions[1]), nil
	}
	for kind, leg := range b.orders {
		if leg.units == 0 {
			continue
		}
		n := float64(leg.units)
		value, err := s.charge(a, leg.units, leg.price/n, leg.rate/n, s.margin.initialRate[kind], true, false, s.ContractSize)
		if err != nil {
			return 0, err
		}
		orders[kind%2] += value
	}
	if largeLeg {
		return max(positions[0]+orders[0], positions[1]+orders[1]), nil
	}
	covered := min(legs[0].units, legs[1].units)
	total := positions[0] + positions[1] + orders[0] + orders[1]
	if covered == 0 {
		return total, nil
	}
	n := float64(legs[0].units) + float64(legs[1].units)
	rate := (s.margin.sideRate(0, false) + s.margin.sideRate(1, false)) / 2
	hedge, err := s.charge(a, covered, (legs[0].price+legs[1].price)/n, (legs[0].rate+legs[1].rate)/n, rate, false, true, s.ContractSize)
	return total + hedge, err
}

func (a accountInfo) calculateFunds(p exposure, specs map[string]symbolSpec, tiers []string) (funds, error) {
	var f funds
	active := len(p.Positions) > 0 || p.Orders > 0
	if a.MarginMode > 2 || (active && a.MarginMode == 1) {
		return f, fmt.Errorf("暂不支持账户保证金模式 %d 的持仓估值", a.MarginMode)
	}
	base := a.Balance + a.Credit + a.Commission
	if a.BlockedProfit > 0 && ((a.MarginMode == 2 && a.ProfitMode == 3) || (a.MarginMode == 0 && a.ProfitMode == 1)) {
		base -= a.BlockedProfit
	}
	floatPL := a.rounded(p.Profit + p.Swap)
	var excluded float64
	for _, pos := range p.Positions {
		s, ok := specs[pos.Symbol]
		if !ok {
			return f, fmt.Errorf("%s 缺少品种规格", pos.Symbol)
		}
		if s.margin.mode == 64 {
			return f, fmt.Errorf("%s 需要抵押品估值", pos.Symbol)
		}
		if pos.Side == "buy" && s.margin.flags&8 != 0 {
			excluded += pos.Profit
		}
	}
	f.equity = a.rounded(base + floatPL)
	f.equityKnown = true
	books := make(map[string]*symbolBook, len(specs))
	var names []string
	for name := range specs {
		books[name] = &symbolBook{}
		names = append(names, name)
	}
	sort.Strings(names)
	for _, pos := range p.Positions {
		s, b := specs[pos.Symbol], books[pos.Symbol]
		units, err := lotUnits(pos.Lots.String())
		if err != nil {
			return f, fmt.Errorf("持仓 #%d 手数无效", pos.Ticket)
		}
		side := 0
		switch pos.Side {
		case "buy":
		case "sell":
			side = 1
		default:
			return f, fmt.Errorf("未知持仓方向 %q", pos.Side)
		}
		if a.MarginMode == 0 && (b.positions[0].units != 0 || b.positions[1].units != 0) {
			return f, fmt.Errorf("%s 净额账户有多条持仓", pos.Symbol)
		}
		b.netPositionContract = pos.contractSize
		fx := pos.marginRate
		if fx == 0 && s.MarginCurrency == a.Currency {
			fx = 1
		}
		if fx == 0 && s.margin.sideRate(side, false) > 0 {
			return f, fmt.Errorf("持仓 #%d 缺少 %s 到 %s 的保证金汇率", pos.Ticket, s.MarginCurrency, a.Currency)
		}
		if err := b.positions[side].add(units, pos.OpenPrice, fx); err != nil {
			return f, fmt.Errorf("持仓 #%d: %w", pos.Ticket, err)
		}
	}
	for _, o := range p.pending {
		b, ok := books[o.symbol]
		if !ok {
			return f, fmt.Errorf("挂单缺少 %s 品种规格", o.symbol)
		}
		if err := b.addOrder(a, specs[o.symbol], o); err != nil {
			return f, fmt.Errorf("%s: %w", o.symbol, err)
		}
	}
	for _, name := range names {
		s := specs[name]
		if s.margin.spreadRules {
			return f, fmt.Errorf("净额账户含跨品种保证金组合规则")
		}
		for _, path := range tiers {
			if matchesSymbolPath(path, s.Path) {
				return f, fmt.Errorf("%s 命中阶梯杠杆规则 %q", name, path)
			}
		}
		v, err := books[name].margin(a, s)
		if err != nil {
			return f, fmt.Errorf("%s: %w", name, err)
		}
		f.used = a.rounded(f.used + v)
		if !validMargin(f.used) {
			return f, fmt.Errorf("%s 已用保证金无效", name)
		}
	}
	switch a.FreeMarginMode {
	case 0:
		floatPL = 0
	case 1:
	case 2:
		floatPL = max(floatPL, 0)
	case 3:
		floatPL = min(floatPL, 0)
	default:
		return f, fmt.Errorf("未知可用保证金盈亏模式 %d", a.FreeMarginMode)
	}
	f.free = a.rounded(base + floatPL - excluded - f.used)
	if f.used > 0 {
		f.level = (f.equity - excluded) / f.used * 100
	}
	return f, nil
}

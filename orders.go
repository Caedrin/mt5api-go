package mt5

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

const (
	cmdTradeRequest  = 12
	cmdTradeResult   = 19
	tradeRequestSize = 248
)

var lotsPattern = regexp.MustCompile(`^[0-9]+(\.[0-9]{1,8})?$`)

func lotUnits(s string) (uint64, error) {
	if !lotsPattern.MatchString(s) {
		return 0, fmt.Errorf("无效手数 %q，应为最多 8 位小数的十进制数", s)
	}
	whole, fraction, _ := strings.Cut(s, ".")
	return strconv.ParseUint(whole+fraction+strings.Repeat("0", 8-len(fraction)), 10, 64)
}

// NewClientOrderID generates a 120-bit identifier that fits in an MT5 comment.
// Generate and persist it with the order intent before submission for crash recovery.
func NewClientOrderID() (string, error) {
	var b [15]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func orderIDForRequest(id string) (string, error) {
	if id == "" {
		return NewClientOrderID()
	}
	return id, validateClientOrderID(id)
}

// A 64-byte UTF-16LE comment leaves 31 code units plus its NUL terminator.
func validateClientOrderID(id string) error {
	if strings.TrimSpace(id) == "" || !utf8.ValidString(id) || strings.ContainsRune(id, 0) || len(utf16.Encode([]rune(id))) > 31 {
		return errors.New("ClientOrderID 必须是非空有效文本，最多 31 个 UTF-16 编码单元且不含 NUL")
	}
	return nil
}

func encodeOrderComment(id string) []byte {
	var field []byte
	for _, u := range utf16.Encode([]rune(id)) {
		field = little.AppendUint16(field, u)
	}
	return little.AppendUint16(field, 0)
}

type marketOrder struct {
	ClientOrderID                      string      `json:"client_order_id,omitempty"`
	PositionID                         uint64      `json:"position_id,string,omitempty"`
	Symbol                             string      `json:"symbol"`
	Side                               string      `json:"side"`
	Lots                               json.Number `json:"lots"`
	Execution                          string      `json:"execution"`
	Filling                            string      `json:"filling"`
	digits, action, sideCode, fillCode uint32
	fillFlags                          uint32
	units                              uint64
	requestPrice                       float64
}

func prepareMarketOrder(spec symbolSpec, side string, units uint64) (marketOrder, error) {
	return buildMarketOrder(spec, side, units, 0)
}

func buildMarketOrder(spec symbolSpec, side string, units, positionID uint64) (marketOrder, error) {
	order := marketOrder{Symbol: spec.Symbol, Side: side, Lots: volumeLots(units), Execution: spec.ExecutionMode, digits: spec.Digits, fillFlags: spec.fillFlags, units: units, PositionID: positionID}
	if side != "buy" && side != "sell" {
		return marketOrder{}, errors.New("方向必须是 buy 或 sell")
	}
	if units == 0 || spec.Symbol == "" || strings.ContainsRune(spec.Symbol, 0) || !utf8.ValidString(spec.Symbol) || len(utf16.Encode([]rune(spec.Symbol))) > 31 {
		return marketOrder{}, errors.New("invalid trade symbol or volume")
	}
	if side == "sell" {
		order.sideCode = 1
	}
	switch spec.ExecutionMode {
	case "market":
		order.action = 3
		if spec.fillFlags&fillFlagIOC != 0 {
			order.Filling, order.fillCode = "IOC", 1
		} else {
			order.Filling = "FOK"
		}
	case "exchange":
		order.action, order.Filling, order.fillCode = 4, "RETURN", 2
	default:
		return marketOrder{}, fmt.Errorf("当前市价下单支持 market 和 exchange 执行模式，%s 使用 %s", spec.Symbol, spec.ExecutionMode)
	}
	return order, nil
}

func (o marketOrder) payload(id uint32) []byte {
	body := make([]byte, tradeRequestSize)
	little.PutUint32(body, id)
	little.PutUint32(body[4:], o.action)
	for i, ch := range utf16.Encode([]rune(o.Symbol)) {
		little.PutUint16(body[8+2*i:], ch)
	}
	little.PutUint64(body[72:], o.units)
	little.PutUint32(body[80:], o.digits)
	little.PutUint32(body[92:], o.sideCode)
	little.PutUint32(body[96:], o.fillCode)
	little.PutUint32(body[104:], o.requestFlags())
	little.PutUint64(body[112:], math.Float64bits(o.requestPrice))
	copy(body[164:228], encodeOrderComment(o.ClientOrderID))
	little.PutUint64(body[228:], o.PositionID)
	return body
}

type orderReport = OrderReport

func (o marketOrder) requestFlags() uint32 {
	if o.PositionID != 0 {
		return 3 // WebTerminal position-close flag plus the base flag.
	}
	return 2
}

// OrderRequestTrace contains the effective order fields and the symbol's allowed fill flags.
type OrderRequestTrace struct {
	RequestID, Action, SideCode, FillCode, FillFlags, Flags, Digits uint32
	PositionID, VolumeUnits                                         uint64
	Symbol, Side, Execution, Filling, ClientOrderID                 string
	Lots                                                            json.Number
	RequestPrice                                                    float64
	PriceQuoteAt                                                    time.Time // Kept for compatibility. Always zero.
}

func (o marketOrder) trace(id uint32) OrderRequestTrace {
	return OrderRequestTrace{
		RequestID: id, ClientOrderID: o.ClientOrderID, PositionID: o.PositionID,
		Symbol: o.Symbol, Side: o.Side, Lots: o.Lots, VolumeUnits: o.units,
		Execution: o.Execution, Action: o.action, SideCode: o.sideCode, Digits: o.digits,
		Filling: o.Filling, FillCode: o.fillCode, FillFlags: o.fillFlags,
		Flags: o.requestFlags(), RequestPrice: o.requestPrice,
	}
}

// OrderWireTiming measures local stages of a trade in milliseconds. SentAt is a UTC anchor.
type OrderWireTiming struct {
	SentAt        time.Time
	PreflightMS   float64 // SDK entry through session setup and required lookups.
	WriterWaitMS  float64 // Time spent waiting for the WebSocket writer.
	RequestHookMS float64 // Time spent in OnOrderRequest.
	SubmitMS      float64 // WebSocket write duration, available when Written is true.
	ConfirmMS     float64 // From completion of the write to the final reply, when Written and Confirmed are true.
	AcceptedMS    *float64
	Written       bool
	Confirmed     bool
}

type OrderReport struct {
	WireTiming *OrderWireTiming `json:"wire_timing,omitempty"`
	// BrokerOffsetSeconds is sampled from the connected account for this order.
	BrokerOffsetSeconds *int64 `json:"broker_offset_seconds,omitempty"`
	marketOrder
	// ResponseMS measures the local WebSocket write to the first attributable broker reply.
	ResponseMS  *float64    `json:"response_ms,omitempty"`
	Status      string      `json:"status"`
	RequestID   uint32      `json:"request_id"`
	Retcode     uint32      `json:"retcode,omitempty"`
	Deal        uint64      `json:"deal_ticket,string"`
	Order       uint64      `json:"order_ticket,string"`
	ResultLots  json.Number `json:"result_lots,omitempty"`
	ResultPrice float64     `json:"result_price,omitempty"`
	Comment     string      `json:"comment,omitempty"`
}

// RequestQuote returns the outgoing request price. The legacy quote timestamp is zero.
func (r OrderReport) RequestQuote() (float64, time.Time) {
	return r.requestPrice, time.Time{}
}

const retcodeRequestAccepted = 10002

func orderStatus(code uint32) string {
	switch code {
	case 0, 10001, retcodeRequestAccepted, 10003, 10028:
		return "processing"
	case 10008:
		return "placed"
	case 10009:
		return "filled"
	case 10010:
		return "partially_filled"
	case 10012, 10031:
		return "unknown"
	case 10007:
		return "canceled"
	case 10004, 10006, 10011, 10013, 10014, 10015, 10016, 10017, 10018, 10019, 10020, 10021, 10022, 10024, 10026, 10027, 10029, 10030, 10032, 10033, 10034, 10035, 10036, 10038, 10039, 10040, 10041, 10042, 10043, 10044, 10045, 10046:
		return "rejected"
	default:
		return "unknown"
	}
}

// applyResult validates the echoed request before making a result visible.
func (report *OrderReport) applyResult(code byte, body []byte) (complete bool, err error) {
	const resultOffset = 4 + tradeRequestSize
	order := report.marketOrder
	if code != 0 || len(body) < resultOffset+128 {
		return true, errors.New("cmd=19 成交回报不完整")
	}
	echo := body[4:resultOffset]
	if little.Uint64(echo[228:]) != order.PositionID || accountText(echo[8:72]) != order.Symbol || little.Uint32(echo[92:]) != order.sideCode || little.Uint64(echo[72:]) != order.units {
		return true, errors.New("cmd=19 请求参数与委托不匹配")
	}
	result := body[resultOffset:]
	retcode := little.Uint32(result)
	status := orderStatus(retcode)
	if status == "processing" {
		return false, nil
	}
	price := moneyAt(result, 28)
	if math.IsNaN(price) || math.IsInf(price, 0) {
		return true, errors.New("cmd=19 回报价格无效")
	}
	report.Status, report.Retcode = status, retcode
	report.Deal, report.Order = little.Uint64(result[4:]), little.Uint64(result[12:])
	report.ResultLots, report.ResultPrice = volumeLots(little.Uint64(result[20:])), price
	report.Comment = accountText(result[64:128])
	return true, nil
}

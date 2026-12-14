package mt5

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"time"
)

const cmdHistory = 5

type historicalOrder = HistoricalOrder

type HistoricalOrder struct {
	Comment       string      `json:"comment,omitempty"`
	Symbol        string      `json:"symbol"`
	State         string      `json:"state"`
	InitialLots   json.Number `json:"initial_lots"`
	RemainingLots json.Number `json:"remaining_lots"`
}

type historicalFill = HistoricalFill

type HistoricalFill struct {
	Ticket   uint64      `json:"deal_ticket,string"`
	Position uint64      `json:"position_id,string"`
	TimeMS   int64       `json:"time_msc"`
	Symbol   string      `json:"symbol"`
	Side     string      `json:"side"`
	Entry    string      `json:"entry"`
	Lots     json.Number `json:"lots"`
	Price    float64     `json:"price"`
}

type orderHistory = OrderHistory

type OrderHistory struct {
	ClientOrderID string           `json:"client_order_id,omitempty"`
	Ticket        uint64           `json:"order_ticket,string"`
	Found         bool             `json:"found"`
	From          string           `json:"from,omitempty"`
	To            string           `json:"to,omitempty"`
	Order         *HistoricalOrder `json:"order"`
	FilledLots    *json.Number     `json:"filled_lots"`
	AveragePrice  *float64         `json:"average_fill_price"`
	Deals         []HistoricalFill `json:"deals"`
	Note          string           `json:"note,omitempty"`
}

func historyRows(body []byte) (deals, orders []byte, err error) {
	deals, rest, err := takeCountedRows(body, dealSize)
	if err != nil {
		return nil, nil, fmt.Errorf("cmd=5 历史成交：%w", err)
	}
	orders, tail, err := takeCountedRows(rest, orderSize)
	if err != nil {
		return nil, nil, fmt.Errorf("cmd=5 历史订单：%w", err)
	}
	if len(bytes.TrimRight(tail, "\x00")) != 0 {
		return nil, nil, errors.New("cmd=5 历史订单之后有未识别数据")
	}
	return deals, orders, nil
}

// ErrAmbiguousClientOrderID means that distinct broker orders share the same comment.
var ErrAmbiguousClientOrderID = errors.New("ClientOrderID 对应多个订单号")

func ticketByComment(deals, orders []byte, id string) (uint64, error) {
	// Include the UTF-16 terminator so an ID never matches a longer ID's prefix.
	key := encodeOrderComment(id)
	var ticket uint64
	match := func(candidate uint64) error {
		if candidate == 0 {
			return fmt.Errorf("ClientOrderID %q 匹配到无订单号的历史记录", id)
		}
		if ticket != 0 && candidate != ticket {
			return fmt.Errorf("%w: %q (%d, %d)", ErrAmbiguousClientOrderID, id, ticket, candidate)
		}
		ticket = candidate
		return nil
	}
	for len(orders) > 0 {
		row := orders[:orderSize]
		if bytes.HasPrefix(row[240:304], key) {
			if err := match(little.Uint64(row)); err != nil {
				return 0, err
			}
		}
		orders = orders[orderSize:]
	}
	for len(deals) > 0 {
		row := deals[:dealSize]
		if little.Uint64(row) != 0 && little.Uint32(row[152:]) <= 1 && bytes.HasPrefix(row[256:320], key) {
			if err := match(little.Uint64(row[72:])); err != nil {
				return 0, err
			}
		}
		deals = deals[dealSize:]
	}
	return ticket, nil
}

func parseOrderHistory(body []byte, ticket uint64, clientOrderID string) (orderHistory, error) {
	deals, orders, err := historyRows(body)
	if err != nil {
		return orderHistory{}, err
	}
	if clientOrderID != "" {
		ticket, err = ticketByComment(deals, orders, clientOrderID)
		if err != nil {
			return OrderHistory{}, err
		}
	}
	result := orderHistory{ClientOrderID: clientOrderID, Ticket: ticket, Deals: []historicalFill{}}
	if ticket == 0 {
		return result, nil
	}
	var expected uint64
	for len(orders) > 0 {
		r := orders[:orderSize]
		orders = orders[orderSize:]
		if little.Uint64(r) == ticket {
			result.Order = &historicalOrder{
				Comment:     accountText(r[240:304]),
				Symbol:      accountText(r[72:136]),
				State:       enumLabel(little.Uint32(r[220:]), "started", "placed", "canceled", "partial", "filled", "rejected", "expired", "request_add", "request_modify", "request_cancel"),
				InitialLots: volumeLots(little.Uint64(r[204:])), RemainingLots: volumeLots(little.Uint64(r[212:])),
			}
			initial, remaining := little.Uint64(r[204:]), little.Uint64(r[212:])
			expected = initial
			if result.Order.State == "partial" && remaining <= initial {
				expected -= remaining
			}
			break
		}
	}

	seen := make(map[uint64]bool)
	var total uint64
	var weighted big.Rat
	for len(deals) > 0 {
		r := deals[:dealSize]
		deals = deals[dealSize:]
		if little.Uint64(r[72:]) != ticket {
			continue
		}
		d, ok := decodeFill(r)
		if !ok || seen[d.Ticket] {
			continue
		}
		seen[d.Ticket] = true
		units := little.Uint64(r[192:])
		// WebTerminal uses price_open on the deal itself for the execution
		// price of entries AND exits. price_close can refer to the position.
		price := d.PriceOpen
		if units == 0 || units > math.MaxUint64-total || math.IsInf(price, 0) || math.IsNaN(price) {
			return orderHistory{}, fmt.Errorf("成交 %d 的手数或价格无效", d.Ticket)
		}
		total += units
		decimal, _ := new(big.Rat).SetString(strconv.FormatFloat(price, 'g', -1, 64))
		weighted.Add(&weighted, decimal.Mul(decimal, new(big.Rat).SetUint64(units)))
		result.Deals = append(result.Deals, historicalFill{Ticket: d.Ticket, Position: d.Position, TimeMS: d.TimeMS,
			Symbol: d.Symbol, Side: d.Side, Entry: d.Entry, Lots: d.Lots, Price: price})
	}
	sort.Slice(result.Deals, func(i, j int) bool {
		a, b := result.Deals[i], result.Deals[j]
		if a.TimeMS == b.TimeMS {
			return a.Ticket < b.Ticket
		}
		return a.TimeMS < b.TimeMS
	})
	result.Found = result.Order != nil || len(result.Deals) > 0
	if result.Found {
		lots := volumeLots(total)
		result.FilledLots = &lots
	}
	if result.Order != nil && (result.Order.State == "filled" || result.Order.State == "partial") && (expected != total || total == 0) {
		result.Note = "订单状态与查询范围内的成交明细不一致，汇总仅覆盖已返回的成交。"
		if total == 0 {
			result.FilledLots = nil
		}
	}
	if total > 0 {
		avg, _ := weighted.Quo(&weighted, new(big.Rat).SetUint64(total)).Float64()
		result.AveragePrice = &avg
	}
	return result, nil
}

// Command 5 accepts two signed 32-bit timestamps in server calendar time.
// Include the entire final day when users supply dates instead of timestamps.
func historyRange(from, to string) ([]byte, error) {
	start, end := int64(0), int64(math.MaxInt32)
	if from != "" {
		t, err := time.Parse(time.DateOnly, from)
		if err != nil {
			return nil, fmt.Errorf("-from 日期格式应为 YYYY-MM-DD")
		}
		start = t.Unix()
	}
	if to != "" {
		t, err := time.Parse(time.DateOnly, to)
		if err != nil {
			return nil, fmt.Errorf("-to 日期格式应为 YYYY-MM-DD")
		}
		end = t.AddDate(0, 0, 1).Unix() - 1
	}
	if start < 0 || end > math.MaxInt32 || start > end {
		return nil, errors.New("历史查询日期超出协议范围，或起始日期晚于结束日期")
	}
	body := make([]byte, 8)
	little.PutUint32(body, uint32(start))
	little.PutUint32(body[4:], uint32(end))
	return body, nil
}

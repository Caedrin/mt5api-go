package mt5

import (
	"context"
	"crypto/aes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"time"
)

const cmdTradePush = 10
const dealSize = 356

type accountDeal = Deal

type Deal struct {
	Comment    string      `json:"comment,omitempty"`
	Ticket     uint64      `json:"deal_ticket,string"`
	Order      uint64      `json:"order_ticket,string"`
	Position   uint64      `json:"position_id,string"`
	TimeMS     int64       `json:"time_msc"`
	Symbol     string      `json:"symbol"`
	Side       string      `json:"side"`
	Entry      string      `json:"entry"`
	Lots       json.Number `json:"lots"`
	PriceOpen  float64     `json:"price_open"`
	PriceClose float64     `json:"price_close"`
	Profit     float64     `json:"profit"`
	Commission float64     `json:"commission"`
	Swap       float64     `json:"swap"`
	Fee        float64     `json:"fee"`
}

func decodeFill(row []byte) (accountDeal, bool) {
	ticket, action := little.Uint64(row), little.Uint32(row[152:])
	if ticket == 0 || action > 1 {
		return accountDeal{}, false
	}
	return accountDeal{
		Comment: accountText(row[256:320]),
		Ticket:  ticket, Order: little.Uint64(row[72:]), Position: little.Uint64(row[248:]),
		TimeMS: int64(little.Uint32(row[80:]))*1000 + int64(int32(little.Uint32(row[340:]))),
		Symbol: accountText(row[88:152]), Side: enumLabel(action, "buy", "sell"),
		Entry: enumLabel(little.Uint32(row[156:]), "in", "out", "inout", "out_by"),
		Lots:  volumeLots(little.Uint64(row[192:])), PriceOpen: moneyAt(row, 160), PriceClose: moneyAt(row, 168),
		Profit: moneyAt(row, 200), Commission: moneyAt(row, 224), Swap: moneyAt(row, 232), Fee: moneyAt(row, 348),
	}, true
}

func appendFill(deals []accountDeal, row []byte) []accountDeal {
	if fill, ok := decodeFill(row); ok {
		return append(deals, fill)
	}
	return deals
}

// Each collection starts with a uint32 count. Check before slicing or converting to int.
func takeCountedRows(body []byte, size int) (rows, rest []byte, err error) {
	if len(body) < 4 {
		return nil, nil, fmt.Errorf("缺少记录数")
	}
	n := uint64(little.Uint32(body)) * uint64(size)
	body = body[4:]
	if n > uint64(len(body)) {
		return nil, nil, fmt.Errorf("记录数组不完整：需要 %d 字节，剩余 %d 字节", n, len(body))
	}
	return body[:n], body[n:], nil
}

func parseDealPush(body []byte) ([]accountDeal, error) {
	var deals []accountDeal
	err := walkTradePush(body, func(operation uint32, deal, _, extra, _ []byte) error {
		if operation == 0 {
			deals = appendFill(deals, deal)
			for len(extra) > 0 {
				deals = appendFill(deals, extra[:dealSize])
				extra = extra[dealSize:]
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return deals, nil
}

func walkTradePush(body []byte, visit func(operation uint32, deal, position, extraDeals, extraPositions []byte) error) error {
	// Build 6230 includes a full order in types 0/1. Type 2 carries a
	// primary deal, position and five account amounts, then two collections.
	const fixed = 12 + dealSize + positionSize + 5*8

	for len(body) > 0 {
		if len(body) < 12 {
			return fmt.Errorf("cmd=10 事件头不完整")
		}
		kind, operation := little.Uint32(body), little.Uint32(body[8:])
		switch kind {
		case 0, 1:
			if len(body) < 12+orderSize {
				return fmt.Errorf("cmd=10 订单记录不完整")
			}
			body = body[12+orderSize:]
		case 2:
			if len(body) < fixed {
				return fmt.Errorf("cmd=10 成交事件不完整")
			}
			extra, tail, err := takeCountedRows(body[fixed:], dealSize)
			if err != nil {
				return err
			}
			positions, rest, err := takeCountedRows(tail, positionSize)
			if err != nil {
				return err
			}
			if err := visit(operation, body[12:12+dealSize], body[12+dealSize:12+dealSize+positionSize], extra, positions); err != nil {
				return err
			}
			body = rest
		default:
			return fmt.Errorf("cmd=10 未知事件类型 %d", kind)
		}
	}
	return nil
}

func monitorDealsAt(ctx context.Context, connect sessionConnector, out, log io.Writer, path string) error {
	enc := json.NewEncoder(out)
	state, err := openDealState(path, func(d Deal) error { return writeStreamJSON(enc, d) }, time.Now())
	if err != nil {
		return err
	}
	defer state.db.Close()
	return monitorStream(ctx, connect, log, "账户成交", func(s *accountSession) error {
		return s.streamDeals(ctx, state)
	})
}

func (s *accountSession) streamDeals(ctx context.Context, state *dealState) error {
	stop := context.AfterFunc(ctx, func() { s.conn.Close() })
	defer stop()
	block, err := aes.NewCipher(s.key)
	if err != nil {
		return err
	}
	// A push can arrive before either the account or history reply. Deliver
	// it immediately through the same durable ticket filter as history.
	handle := func(cmd uint16, body []byte) error {
		if cmd != cmdTradePush {
			return nil
		}
		deals, err := parseDealPush(body)
		if err != nil {
			return err
		}
		for _, d := range deals {
			if err := state.emit(d); err != nil {
				return err
			}
		}
		return nil
	}
	s.onPush = handle
	defer func() { s.onPush = nil }()
	s.conn.SetReadLimit(64 << 20)
	header, err := s.snapshotRequest(ctx, cmdAccount)
	if err != nil {
		return err
	}
	a, err := parseAccount(header)
	if err != nil {
		return err
	}
	startMS, through, err := state.bounds(a.serverOffsetSeconds)
	if err != nil {
		return err
	}
	now := time.Now().Unix() + a.serverOffsetSeconds
	if now < 0 || now > math.MaxInt32 || startMS < 0 || startMS/1000 > math.MaxInt32 {
		return fmt.Errorf("成交历史查询时间超出协议范围")
	}
	// Overlap one broker day for late-visible records and DST changes.
	// Never move the checkpoint past an unvalidated or partially emitted page.
	const day = int64(24 * 60 * 60)
	from := max(startMS/1000, min(now, through)-day)
	for from <= now {
		if err := ctx.Err(); err != nil {
			return err
		}
		to := min(from+day-1, now)
		period := little.AppendUint32(nil, uint32(from))
		period = little.AppendUint32(period, uint32(to))
		body, err := s.request(ctx, cmdHistory, period)
		if err != nil {
			return fmt.Errorf("补查账户成交: %w", err)
		}
		rows, _, err := historyRows(body)
		if err != nil {
			return err
		}
		var history []accountDeal
		for len(rows) > 0 {
			d, ok := decodeFill(rows[:dealSize])
			rows = rows[dealSize:]
			if ok && d.TimeMS >= startMS {
				history = append(history, d)
			}
		}
		sort.Slice(history, func(i, j int) bool {
			if history[i].TimeMS == history[j].TimeMS {
				return history[i].Ticket < history[j].Ticket
			}
			return history[i].TimeMS < history[j].TimeMS
		})
		for _, d := range history {
			if err := state.emit(d); err != nil {
				return err
			}
		}
		if to > through {
			if err := state.advance(to); err != nil {
				return err
			}
		}
		from = to + 1
	}
	s.onPush = nil
	return s.readPushes(ctx, block, handle, cmdTradePush)
}

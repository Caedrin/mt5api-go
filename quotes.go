package mt5

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"time"
)

const (
	cmdSubscribe      = 7
	cmdTick           = 8
	cmdMarketSnapshot = 17
	cmdHeartbeat      = 51
)

type marketQuote struct {
	Symbol       string      `json:"symbol"`
	Bid          json.Number `json:"bid"`
	Ask          json.Number `json:"ask"`
	ServerTimeMS int64       `json:"server_time_msc"`
	ReceivedAt   time.Time   `json:"received_at"`
}

type quoteState struct {
	bid, ask, last             float64 // integer price units on the wire
	bidTime, askTime, lastTime int64
	lastBid, lastAsk           json.Number // last prices printed at the symbol's precision
}

// The initial market snapshot and later ticks have different presence masks.
// A batch can contain multiple instruments and one-sided updates.
func (q *quoteState) update(cmd uint16, body []byte, spec symbolSpec, emit func(marketQuote) error) error {
	return walkQuoteRows(cmd, body, func(id uint32, row []byte) error {
		if id != spec.ID {
			return nil
		}
		q.apply(cmd, row)
		quote, ok := q.prices(spec)
		if !ok || (quote.Bid == q.lastBid && quote.Ask == q.lastAsk) {
			return nil
		}
		if err := emit(quote); err != nil {
			return err
		}
		q.lastBid, q.lastAsk = quote.Bid, quote.Ask
		return nil
	})
}

func walkQuoteRows(cmd uint16, body []byte, visit func(uint32, []byte) error) error {
	size := 50
	if cmd == cmdMarketSnapshot {
		size = 274
	}
	if len(body)%size != 0 {
		return fmt.Errorf("行情命令 %d 回包长度异常 (%d 字节)", cmd, len(body))
	}
	for len(body) > 0 {
		row := body[:size]
		body = body[size:]
		if err := visit(little.Uint32(row), row); err != nil {
			return err
		}
	}
	return nil
}
func (q *quoteState) apply(cmd uint16, row []byte) int64 {
	var stamp int64
	var hasBid, hasAsk, hasLast bool
	var bid, ask, last float64
	if cmd == cmdMarketSnapshot {
		if little.Uint16(row[272:])&1 != 0 { // delayed feed
			return 0
		}
		mask := little.Uint64(row[4:])
		hasBid, hasAsk = mask&1 != 0, mask&8 != 0
		hasLast, last = mask&64 != 0, moneyAt(row, 68)
		stamp = int64(little.Uint64(row[208:]))
		if stamp <= 0 {
			stamp = int64(little.Uint32(row[12:])) * 1000
		}
		bid, ask = moneyAt(row, 20), moneyAt(row, 44)
	} else {
		if little.Uint16(row[48:])&512 != 0 { // delayed feed
			return 0
		}
		mask := little.Uint32(row[8:])
		hasBid, hasAsk = mask&1 != 0, mask&2 != 0
		hasLast, last = mask&4 != 0, moneyAt(row, 28)
		stamp = int64(little.Uint32(row[4:]))*1000 + int64(little.Uint32(row[44:]))
		bid, ask = moneyAt(row, 12), moneyAt(row, 20)
	}
	if hasBid && stamp > 0 && stamp >= q.bidTime && !math.IsNaN(bid) && !math.IsInf(bid, 0) {
		q.bid, q.bidTime = bid, stamp
	}
	if hasAsk && stamp > 0 && stamp >= q.askTime && !math.IsNaN(ask) && !math.IsInf(ask, 0) {
		q.ask, q.askTime = ask, stamp
	}
	if hasLast && stamp > 0 && stamp >= q.lastTime && !math.IsNaN(last) && !math.IsInf(last, 0) {
		q.last, q.lastTime = last, stamp
	}
	return stamp
}

func (q quoteState) prices(spec symbolSpec) (marketQuote, bool) {
	bid, ask := q.sides(spec)
	if bid == 0 || ask == 0 {
		return marketQuote{}, false
	}
	format := func(v float64) json.Number {
		return json.Number(strconv.FormatFloat(v, 'f', int(spec.Digits), 64))
	}
	return marketQuote{Symbol: spec.Symbol, Bid: format(bid), Ask: format(ask),
		ServerTimeMS: max(q.bidTime, q.askTime), ReceivedAt: time.Now().UTC()}, true
}

func (q quoteState) sides(spec symbolSpec) (float64, float64) {
	scale := math.Pow10(int(spec.Digits))
	bid, ask := q.bid/scale, q.ask/scale
	if q.bidTime == 0 || q.askTime == 0 || q.bid == 0 || q.ask == 0 {
		if spec.spreadAdjustment != 0 {
			return 0, 0
		}
		return bid, ask
	}
	// Group spread adjustments are in points. For odd spreads the terminal
	// allocates the remainder to the bid side.
	if adj := spec.spreadAdjustment; adj != 0 && spec.Point > 0 {
		balance := float64(spec.spreadBalance)
		if adj > 0 {
			balance = -balance
		}
		change := float64(adj-adj/2) + balance
		spreadPoints := math.Round((ask-bid)/spec.Point + float64(adj))
		bid = math.Round((bid-change*spec.Point)*scale) / scale
		ask = bid + spreadPoints*spec.Point
	}
	if bid > ask {
		return 0, 0
	}
	return bid, ask
}

func monitorQuotes(ctx context.Context, connect sessionConnector, symbol string, out, log io.Writer) error {
	enc := json.NewEncoder(out)
	var state quoteState
	return monitorStream(ctx, connect, log, symbol+" 行情", func(s *accountSession) error {
		// Keep only what was printed. Both raw sides and their timestamps
		// must come from the new subscription before emitting another quote.
		state = quoteState{lastBid: state.lastBid, lastAsk: state.lastAsk}
		return s.streamQuotes(ctx, symbol, &state, func(q marketQuote) error { return writeStreamJSON(enc, q) })
	})
}

func (s *accountSession) streamQuotes(ctx context.Context, symbol string, state *quoteState, emit func(marketQuote) error) error {
	stop := context.AfterFunc(ctx, func() { s.conn.Close() })
	defer stop()
	spec, err := s.symbolInfo(ctx, symbol)
	if err != nil {
		return err
	}
	if spec.Digits > 16 || math.IsNaN(spec.Point) || math.IsInf(spec.Point, 0) {
		return fmt.Errorf("%s 报价精度无效", symbol)
	}
	if err := s.conn.SetWriteDeadline(time.Now().Add(15 * time.Second)); err != nil {
		return err
	}
	block, err := aes.NewCipher(s.key)
	if err != nil {
		return err
	}
	payload := make([]byte, 8)
	little.PutUint32(payload, 1)
	little.PutUint32(payload[4:], spec.ID)
	if err := writeCommand(s.conn, block, cmdSubscribe, payload); err != nil {
		return err
	}
	return s.readPushes(ctx, block, func(cmd uint16, body []byte) error {
		if cmd == cmdSubscribe {
			return nil
		}
		return state.update(cmd, body, spec, emit)
	}, cmdSubscribe, cmdTick, cmdMarketSnapshot)
}

func (s *accountSession) readPushes(ctx context.Context, block cipher.Block, handle func(uint16, []byte) error, commands ...uint16) error {
	return s.readTimedPushes(ctx, block, func(cmd uint16, body []byte, _ time.Time) error { return handle(cmd, body) }, commands...)
}
func (s *accountSession) readTimedPushes(ctx context.Context, block cipher.Block, handle func(uint16, []byte, time.Time) error, commands ...uint16) error {
	streamCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); s.heartbeat(streamCtx, block) }()
	defer func() { cancel(); <-done }()
	for {
		// Heartbeat replies keep a quiet market's connection alive.
		if err := s.conn.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
			return err
		}
		kind, frame, err := s.conn.ReadMessage()
		received := time.Now().UTC()
		var reply []byte
		if err == nil {
			reply, err = decodeReply(block, kind, frame)
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("读取 MT5 推送: %w", err)
		}
		cmd := little.Uint16(reply[2:])
		if cmd != cmdHeartbeat && !slices.Contains(commands, cmd) {
			continue
		}
		if reply[4] != 0 {
			return fmt.Errorf("推送命令 %d 返回错误码 %d", cmd, reply[4])
		}
		if cmd == cmdHeartbeat {
			continue
		}
		if err := handle(cmd, reply[5:], received); err != nil {
			return err
		}
	}
}

// After subscribing this goroutine is the sole WebSocket data writer.
func (s *accountSession) heartbeat(ctx context.Context, block cipher.Block) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			err := s.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err != nil || writeCommand(s.conn, block, cmdHeartbeat, nil) != nil {
				s.conn.Close() // wake the reader so it can report the disconnect
				return
			}
		}
	}
}

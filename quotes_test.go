package mt5

import (
	"bytes"
	"context"
	"crypto/aes"
	"encoding/json"
	"github.com/gorilla/websocket"
	"io"
	"math"
	"strings"
	"testing"
)

func TestQuotesResumeWithFreshSubscription(t *testing.T) {
	const name = "XAUUSD"
	out := reconnectOutput(t, func(c *websocket.Conn, resumed bool) {
		id := uint32(72)
		if resumed {
			id = 91
		}
		dir := make([]byte, 4+symbolDirectorySize)
		little.PutUint32(dir, 1)
		putSymbolText(dir[4:], name)
		little.PutUint32(dir[4+196:], id)
		spec := make([]byte, 4+symbolSpecSize)
		little.PutUint32(spec, 1)
		putSymbolText(spec[4:], name)
		little.PutUint32(spec[4+1412:], id)
		little.PutUint32(spec[4+1392:], 2)
		ids := symbolIDsPayload([]uint32{id})
		block, _ := aes.NewCipher(handshakeKey[:])
		for _, step := range []struct {
			cmd        uint16
			req, reply []byte
		}{
			{cmdSymbolDirectory, nil, dir}, {cmdSymbolSpec, ids, spec}, {cmdAccount, nil, make([]byte, 816)}, {cmdSubscribe, ids, nil},
		} {
			_, frame, err := c.ReadMessage()
			if err != nil {
				t.Error(err)
				return
			}
			req, err := decodeFrame(block, frame)
			if err != nil || len(req) < 4 || little.Uint16(req[2:]) != step.cmd || !bytes.Equal(req[4:], step.req) {
				t.Errorf("unexpected request for step %d", step.cmd)
				return
			}
			sendTestPush(t, c, step.cmd, step.reply)
		}
		if !resumed {
			sendTestPush(t, c, cmdTick, fundsTick(id, 500, 3, 100, 120))
			return
		}
		// Do not reuse the first session's ask on a bid-only tick. The
		// first complete pair repeats the last printed pair and is silent.
		batch := fundsTick(id, 1, 1, 101, 0)
		batch = append(batch, fundsTick(id, 2, 1, 100, 0)...)
		batch = append(batch, fundsTick(id, 3, 2, 0, 120)...)
		batch = append(batch, fundsTick(id, 4, 1, 110, 0)...)
		sendTestPush(t, c, cmdTick, batch)
	}, func(ctx context.Context, connect sessionConnector, out, log io.Writer) error {
		return monitorQuotes(ctx, connect, name, out, log)
	})
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 2 {
		t.Fatal(out)
	}
	for i, want := range []string{"1.00", "1.10"} {
		var q marketQuote
		if err := json.Unmarshal([]byte(lines[i]), &q); err != nil || q.Symbol != name || q.Bid.String() != want || q.Ask.String() != "1.20" {
			t.Fatal(out, err)
		}
	}
}

func TestQuoteMergesLiveSides(t *testing.T) {
	const id = 72
	spec := symbolSpec{Symbol: "XAUUSD", ID: id, Digits: 3, Point: 0.001}
	tick := func(symbol, ms, fields uint32, bid, ask float64, flags uint16) []byte {
		row := make([]byte, 50)
		little.PutUint32(row, symbol)
		little.PutUint32(row[4:], 123)
		little.PutUint32(row[8:], fields)
		little.PutUint64(row[12:], math.Float64bits(bid))
		little.PutUint64(row[20:], math.Float64bits(ask))
		little.PutUint32(row[44:], ms)
		little.PutUint16(row[48:], flags)
		return row
	}
	var state quoteState
	var quotes []marketQuote
	emit := func(q marketQuote) error {
		quotes = append(quotes, q)
		return nil
	}
	batch := append(tick(1, 10, 3, 1, 2, 0), tick(id, 20, 3, 1, 2, 512)...)
	batch = append(batch, tick(id, 30, 1, 3735046, 0, 0)...)
	if err := state.update(cmdTick, batch, spec, emit); err != nil {
		t.Fatal(err)
	}
	if len(quotes) != 0 {
		t.Fatal("missing live ask")
	}
	batch = append(tick(id, 25, 1, 1, 0, 0), tick(id, 31, 2, 0, 3735214, 0)...)
	if err := state.update(cmdTick, batch, spec, emit); err != nil {
		t.Fatal(err)
	}
	// A duplicate across frames, followed by an ask-only move and a round
	// trip in the bid. Every distinct pair within this batch must be emitted.
	batch = tick(id, 32, 3, 3735046, 3735214, 0)
	batch = append(batch, tick(id, 33, 2, 0, 3735215, 0)...)
	batch = append(batch, tick(id, 34, 1, 3735047, 0, 0)...)
	batch = append(batch, tick(id, 35, 1, 3735046, 0, 0)...)
	if err := state.update(cmdTick, batch, spec, emit); err != nil {
		t.Fatal(err)
	}
	wantBid := []string{"3735.046", "3735.046", "3735.047", "3735.046"}
	wantAsk := []string{"3735.214", "3735.215", "3735.215", "3735.215"}
	wantTime := []int64{123031, 123033, 123034, 123035}
	if len(quotes) != len(wantBid) {
		t.Fatalf("unexpected sequence %+v", quotes)
	}
	for i, q := range quotes {
		if q.Bid.String() != wantBid[i] || q.Ask.String() != wantAsk[i] || q.ServerTimeMS != wantTime[i] {
			t.Fatalf("unexpected quote %d: %+v", i, q)
		}
	}
}

func TestQuoteInitialSnapshot(t *testing.T) {
	var state quoteState
	row := make([]byte, 274)
	little.PutUint32(row, 72)
	little.PutUint64(row[4:], 1|8)
	little.PutUint64(row[20:], math.Float64bits(10000))
	little.PutUint64(row[44:], math.Float64bits(10020))
	little.PutUint64(row[208:], 123456)
	spec := symbolSpec{ID: 72, Digits: 2, Point: 0.01, spreadAdjustment: 5, spreadBalance: 1}
	var got marketQuote
	emit := func(q marketQuote) error { got = q; return nil }
	if err := state.update(cmdMarketSnapshot, row, spec, emit); err != nil {
		t.Fatal(err)
	}
	if got.Bid != "99.98" || got.Ask != "100.23" || got.ServerTimeMS != 123456 {
		t.Fatalf("unexpected adjusted snapshot %+v", got)
	}
	if err := state.update(cmdMarketSnapshot, row[:len(row)-1], spec, emit); err == nil {
		t.Fatal("accepted truncated snapshot")
	}
}

package mt5

import (
	"context"
	"crypto/aes"
	"encoding/json"
	"io"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func fillFixture(ticket uint64, action uint32) []byte {
	row := make([]byte, dealSize)
	little.PutUint64(row, ticket)
	little.PutUint64(row[72:], 123)
	little.PutUint32(row[80:], 1000)
	putSymbolText(row[88:], "XAUUSD")
	little.PutUint32(row[152:], action)
	little.PutUint32(row[156:], 1)
	little.PutUint64(row[160:], math.Float64bits(3710.25))
	little.PutUint64(row[168:], math.Float64bits(3714.75))
	little.PutUint64(row[192:], 1_500_000)
	little.PutUint64(row[224:], math.Float64bits(-0.32))
	little.PutUint64(row[248:], 77)
	little.PutUint32(row[340:], 321)
	return row
}

func tradeFixture(operation uint32, primary []byte, extra ...[]byte) []byte {
	body := make([]byte, 12+dealSize+positionSize+40)
	little.PutUint32(body, 2)
	little.PutUint32(body[8:], operation)
	copy(body[12:], primary)
	body = little.AppendUint32(body, uint32(len(extra)))
	for _, row := range extra {
		body = append(body, row...)
	}
	body = little.AppendUint32(body, 1)
	return append(body, make([]byte, positionSize)...)
}

func TestStreamDealsJSONLines(t *testing.T) {
	const ticket = 9_007_199_254_740_993
	first, second := fillFixture(ticket, 0), fillFixture(ticket+1, 1)
	body := make([]byte, 12+orderSize)
	body = append(body, tradeFixture(0, first, first, second)...)
	body = append(body, tradeFixture(1, fillFixture(3, 0))...)
	body = append(body, tradeFixture(2, fillFixture(4, 1))...)
	body = append(body, tradeFixture(0, fillFixture(5, 2), fillFixture(0, 0))...)
	path := filepath.Join(t.TempDir(), "progress.db")
	run := func(ctx context.Context, connect sessionConnector, out, log io.Writer) error {
		return monitorDealsAt(ctx, connect, out, log, path)
	}
	now := time.Now()
	state, err := openDealState(path, func(Deal) error { return nil }, now.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	state.db.Close()
	historical := func(id uint64) []byte {
		row := fillFixture(id, 0)
		little.PutUint32(row[80:], uint32(now.Add(-time.Second).Unix()))
		return row
	}
	handleRecovery := func(conn *websocket.Conn, rows ...[]byte) {
		t.Helper()
		block, _ := aes.NewCipher(handshakeKey[:])
		for _, cmd := range []uint16{cmdAccount, cmdHistory} {
			_, frame, err := conn.ReadMessage()
			if err != nil {
				t.Error(err)
				return
			}
			req, err := decodeFrame(block, frame)
			if err != nil || len(req) < 4 || little.Uint16(req[2:]) != cmd {
				t.Errorf("expected cmd %d", cmd)
				return
			}
			if cmd == cmdAccount {
				sendTestPush(t, conn, cmd, make([]byte, 816))
				continue
			}
			if len(req) != 12 || int64(little.Uint32(req[4:])) > now.Add(-time.Second).Unix() || int64(little.Uint32(req[8:])) < now.Add(-time.Second).Unix() {
				t.Error("missing history interval")
				return
			}
			b := little.AppendUint32(nil, uint32(len(rows)))
			for _, r := range rows {
				b = append(b, r...)
			}
			sendTestPush(t, conn, cmd, little.AppendUint32(b, 0))
		}
	}
	out := reconnectOutput(t, func(conn *websocket.Conn, resumed bool) {
		if !resumed {
			handleRecovery(conn, fillFixture(99, 0)) // predates first start
			sendTestPush(t, conn, cmdTradePush, tradeFixture(0, first))
			return
		}
		sendTestPush(t, conn, cmdTradePush, tradeFixture(0, first)) // interleaved with recovery
		handleRecovery(conn, historical(ticket), historical(ticket+2), historical(ticket+2))
		for _, cmd := range []uint16{cmdTick, cmdTradePush, cmdTradePush} {
			sendTestPush(t, conn, cmd, body)
		}
	}, run)
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected three distinct fills, got %s", out)
	}
	for i, line := range lines {
		var deal accountDeal
		if err := json.Unmarshal([]byte(line), &deal); err != nil {
			t.Fatal(err)
		}
		if deal.Ticket != []uint64{ticket, ticket + 2, ticket + 1}[i] || deal.Order != 123 || deal.Position != 77 || (i != 1 && deal.TimeMS != 1000321) ||
			deal.Lots != "0.015" || deal.Symbol != "XAUUSD" || deal.Entry != "out" || deal.Side != []string{"buy", "buy", "sell"}[i] ||
			deal.PriceOpen != 3710.25 || deal.PriceClose != 3714.75 || deal.Commission != -0.32 {
			t.Fatalf("incorrect fill: %+v", deal)
		}
	}
	// Simulate a new process by closing and reopening the same disk state.
	out = reconnectOutput(t, func(conn *websocket.Conn, resumed bool) {
		handleRecovery(conn, historical(ticket), historical(ticket+1), historical(ticket+2), historical(ticket+3))
		sendTestPush(t, conn, cmdTradePush, tradeFixture(0, historical(ticket+3)))
	}, run)
	var recovered accountDeal
	if strings.Count(out, "\n") != 1 || json.Unmarshal([]byte(out), &recovered) != nil || recovered.Ticket != ticket+3 {
		t.Fatalf("restart output: %s", out)
	}
}

func TestDealPushRejectsTruncatedCollections(t *testing.T) {
	body := tradeFixture(0, fillFixture(1, 0), fillFixture(2, 1))
	for _, n := range []int{2, 12, 752, 756, 1114, len(body) - 1} {
		if deals, err := parseDealPush(body[:n]); err == nil || len(deals) != 0 {
			t.Fatalf("accepted partial push of %d bytes", n)
		}
	}
	little.PutUint32(body[752:], math.MaxUint32)
	if _, err := parseDealPush(body); err == nil {
		t.Fatal("accepted invalid deal count")
	}
}

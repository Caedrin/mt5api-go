package mt5

import (
	"context"
	"crypto/aes"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestHistoryBarsOverWebTerminal(t *testing.T) {
	const start = 1_700_000_000
	const end = start + 3600
	const symbol = "SILVER#"
	header, _, _, _ := tradableFundsFixture()
	block, _ := aes.NewCipher(handshakeKey[:])
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		for {
			_, frame, err := ws.ReadMessage()
			if err != nil {
				return
			}
			req, err := decodeFrame(block, frame)
			if err != nil || len(req) < 4 {
				t.Error("invalid WebTerminal frame")
				return
			}
			cmd := little.Uint16(req[2:])
			switch cmd {
			case 0:
				sendTestPush(t, ws, cmd, append(make([]byte, 66), handshakeKey[:]...))
			case 28:
				sendTestPush(t, ws, cmd, make([]byte, 168))
			case cmdAccount:
				sendTestPush(t, ws, cmd, header)
			case cmdPositions:
				sendTestPush(t, ws, cmd, make([]byte, 8))
			case cmdHeartbeat:
				sendTestPush(t, ws, cmd, nil)
			case 11:
				body := req[4:]
				if len(body) != 74 || accountText(body[:64]) != symbol || little.Uint16(body[64:]) != 16385 ||
					little.Uint32(body[66:]) != start || little.Uint32(body[70:]) != end {
					t.Error("unexpected historical rates request")
					return
				}
				var reply []byte
				for _, stamp := range []uint32{end + 3600, end, start, start - 3600} {
					reply = append(reply, rateBarFixture(stamp, 48)...)
				}
				sendTestPush(t, ws, cmd, reply)
			}
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, err := Connect(ctx, Config{Server: "Fixture", IP: server.Listener.Addr().String(), Login: 42, Password: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	from, to := time.Unix(start, 0), time.Unix(end, 0)
	bars, err := client.HistoryBars(ctx, symbol, TimeframeH1, from, to)
	if err != nil || len(bars) != 2 {
		t.Fatalf("bars=%+v, err=%v", bars, err)
	}
	want := Bar{Time: from.UTC(), Open: 100.25, High: 101, Low: 99, Close: 100.5, TickVolume: 1234, Spread: 17}
	if bars[0] != want || !bars[1].Time.Equal(to) {
		t.Fatalf("unexpected bars %+v", bars)
	}
}

func TestParseRateBarsWithOverlappingRecordLengths(t *testing.T) {
	for _, tc := range []struct{ size, count int }{{48, 7}, {56, 6}} {
		var reply []byte
		for i := 0; i < tc.count; i++ {
			reply = append(reply, rateBarFixture(uint32(1_700_000_000+i*60), tc.size)...)
		}
		bars, err := parseRateBars(reply)
		if err != nil || len(bars) != tc.count {
			t.Fatalf("record size %d: got %d bars, err=%v", tc.size, len(bars), err)
		}
		if tc.size == 56 && (!bars[0].HasRealVolume || bars[0].RealVolume != 4567) {
			t.Fatalf("unexpected extended bar %+v", bars[0])
		}
	}
	if bars, err := parseRateBars(nil); len(bars) != 0 || err != nil {
		t.Fatalf("empty response: bars=%+v, err=%v", bars, err)
	}
	if _, err := parseRateBars(make([]byte, 49)); err == nil {
		t.Fatal("accepted a truncated response")
	}
}

func TestHistoryBarsRejectsUnencodableRequest(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	for _, tc := range []struct {
		symbol    string
		timeframe Timeframe
		to        time.Time
	}{
		{strings.Repeat("𐐀", 17), TimeframeM1, now},
		{"SILVER#", 0, now},
		{"SILVER#", TimeframeM1, now.Add(-time.Nanosecond)},
		{"SILVER#", TimeframeM1, time.Unix(math.MaxInt32+1, 0)},
	} {
		var client *Client // Validation must happen before contacting a session.
		if _, err := client.HistoryBars(context.Background(), tc.symbol, tc.timeframe, now, tc.to); err == nil {
			t.Fatalf("accepted invalid request %+v", tc)
		}
	}
}

func rateBarFixture(stamp uint32, size int) []byte {
	row := little.AppendUint32(nil, stamp)
	for _, value := range []float64{100.25, 101, 99, 100.5} {
		row = little.AppendUint64(row, math.Float64bits(value))
	}
	row = little.AppendUint64(row, 1234)
	row = little.AppendUint32(row, 17)
	if size == 56 {
		row = little.AppendUint64(row, 4567)
	}
	return row
}

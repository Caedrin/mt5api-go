package mt5

import (
	"context"
	"crypto/aes"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestClientOrderIDValidation(t *testing.T) {
	// The UTF-16 field holds 31 code units plus a terminator, including surrogate pairs.
	id := strings.Repeat("金", 29) + "🟡"
	if err := validateClientOrderID(id); err != nil {
		t.Fatal(err)
	}
	raw := (marketOrder{ClientOrderID: id, PositionID: 123}).payload(9)
	if accountText(raw[164:228]) != id || little.Uint16(raw[226:]) != 0 || little.Uint64(raw[228:]) != 123 {
		t.Fatal("comment spilled into position field")
	}
	var client Client
	for _, bad := range []string{id + "x", "a\x00b", "\xff", "  "} {
		if _, err := client.PlaceMarketOrder(context.Background(), MarketOrderRequest{Symbol: "S", Side: "buy", Lots: "1", ClientOrderID: bad}); err == nil {
			t.Fatal("accepted invalid open ID")
		}
		if _, err := client.ClosePosition(context.Background(), CloseRequest{PositionID: 1, ClientOrderID: bad}); err == nil {
			t.Fatal("accepted invalid close ID")
		}
		if _, err := client.OrderHistoryByClientOrderID(context.Background(), bad, "", ""); err == nil {
			t.Fatal("accepted invalid query ID")
		}
	}
	if _, err := client.OrderHistoryByClientOrderID(context.Background(), "", "", ""); err == nil {
		t.Fatal("empty query matched untagged history")
	}
}

func TestOrderCommentHistoryMatching(t *testing.T) {
	ticket := uint64(9007199254740993)
	const id = "gh-金-17"
	order := historyOrderFixture(ticket, 3)
	little.PutUint64(order[212:], 3000000)
	putSymbolText(order[240:], id)
	deal := fillFixture(7, 1)
	little.PutUint64(deal[72:], ticket)
	little.PutUint64(deal[192:], 1000000)
	putSymbolText(deal[256:], id)
	untagged := append([]byte(nil), deal...)
	clear(untagged[256:320])
	taggedOther := append([]byte(nil), deal...)
	little.PutUint64(taggedOther[72:], ticket+1)
	prefix := historyOrderFixture(ticket+2, 4)
	putSymbolText(prefix[240:], id+"0")
	service := append([]byte(nil), taggedOther...)
	little.PutUint32(service[152:], 2)

	for _, tc := range []struct {
		name          string
		orders, fills [][]byte
		found         bool
		lots          string
		ambiguous     bool
	}{
		{"order comment only", [][]byte{order, prefix}, [][]byte{untagged, service}, true, "0.01", false},
		{"deal comment only", nil, [][]byte{deal}, true, "0.01", false},
		{"same ticket multiple matches", [][]byte{order}, [][]byte{deal, deal}, true, "0.01", false},
		{"missing partial fills", [][]byte{order}, nil, true, "", false},
		{"no exact match", [][]byte{prefix}, [][]byte{untagged}, false, "", false},
		{"different tickets", [][]byte{order}, [][]byte{taggedOther}, false, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, err := parseOrderHistory(historyFrame(tc.fills, tc.orders), 0, id)
			if tc.ambiguous {
				if !errors.Is(err, ErrAmbiguousClientOrderID) || h.Ticket != 0 {
					t.Fatalf("%+v %v", h, err)
				}
				return
			}
			if err != nil || h.Found != tc.found || h.ClientOrderID != id || h.Found && h.Ticket != ticket {
				t.Fatalf("%+v %v", h, err)
			}
			if tc.lots == "" {
				if h.FilledLots != nil {
					t.Fatalf("unknown quantity shown as %s", *h.FilledLots)
				}
			} else if h.FilledLots == nil || h.FilledLots.String() != tc.lots {
				t.Fatalf("summary %+v", h)
			}
		})
	}
}

// The broker has committed a trade when the sending socket drops. Only cmd=5
// on a newly logged-in connection may recover its ticket and executions.
func TestClientOrderIDReconnect(t *testing.T) {
	for _, kind := range []string{"open", "close"} {
		t.Run(kind, func(t *testing.T) {
			header, book, directory, record := tradableFundsFixture()
			little.PutUint64(book[4:], 77)
			const ticket = uint64(9007199254740993)
			history := make(chan []byte, 1)
			var requests atomic.Int32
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
						t.Error("bad frame")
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
						sendTestPush(t, ws, cmd, book)
					case cmdSymbolDirectory:
						sendTestPush(t, ws, cmd, directory)
					case cmdSymbolSpec:
						sendTestPush(t, ws, cmd, record)
					case cmdHeartbeat, cmdLogout:
						sendTestPush(t, ws, cmd, nil)
					case cmdTradeRequest:
						if requests.Add(1) != 1 {
							t.Error("unexpected duplicate order")
							return
						}
						payload := req[4:]
						comment := accountText(payload[164:228])
						if comment == "" || kind == "close" && (comment != "gh-close-77" || little.Uint64(payload[228:]) != 77) {
							t.Error("wrong outgoing comment or position")
							return
						}
						o := historyOrderFixture(ticket, 4)
						putSymbolText(o[240:], comment)
						first := fillFixture(21, little.Uint32(payload[92:]))
						little.PutUint64(first[72:], ticket)
						little.PutUint64(first[192:], 1000000)
						little.PutUint64(first[160:], math.Float64bits(100))
						second := append([]byte(nil), first...)
						little.PutUint64(second, 22)
						little.PutUint64(second[192:], 3000000)
						little.PutUint64(second[160:], math.Float64bits(104))
						// Only one fill retains the comment. Both must be counted exactly once.
						putSymbolText(first[256:], comment)
						history <- historyFrame([][]byte{first, second, second}, [][]byte{o})
						return
					case cmdHistory:
						select {
						case b := <-history:
							sendTestPush(t, ws, cmd, b)
						default:
							t.Error("history before submission")
							return
						}
					default:
						t.Errorf("unexpected command %d", cmd)
						return
					}
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, err := Connect(ctx, Config{Server: "Fixture", IP: server.Listener.Addr().String(), Login: 42, Password: "test"})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if err = c.UpdateQuote(Quote{Symbol: "GOLD#", Bid: 100, Ask: 101, At: time.Now()}); err != nil {
				t.Fatal(err)
			}
			var report OrderReport
			originalSession := c.rpc.Load()
			if kind == "open" {
				report, err = c.PlaceMarketOrder(ctx, MarketOrderRequest{Symbol: "GOLD#", Side: "buy", Lots: "0.04"})
			} else {
				report, err = c.ClosePosition(ctx, CloseRequest{PositionID: 77, Lots: "0.04", ClientOrderID: "gh-close-77"})
			}
			if !errors.Is(err, ErrOrderUnknown) || report.ClientOrderID == "" || report.Order != 0 || report.RequestID == 0 {
				t.Fatalf("lost reply %+v, %v", report, err)
			}
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for c.rpc.Load() == originalSession || c.TradingEndpoint() == "" {
				select {
				case <-ctx.Done():
					t.Fatal("trading connection did not recover in the background")
				case <-tick.C:
				}
			}
			h, err := c.OrderHistoryByClientOrderID(ctx, report.ClientOrderID, "", "")
			if err != nil || !h.Found || h.Ticket != ticket || h.ClientOrderID != report.ClientOrderID || h.FilledLots == nil || *h.FilledLots != "0.04" || h.AveragePrice == nil || *h.AveragePrice != 103 || len(h.Deals) != 2 || requests.Load() != 1 {
				t.Fatalf("recovery %+v %v", h, err)
			}
		})
	}
}

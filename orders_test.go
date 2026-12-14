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

func goldOrderSpec() symbolSpec {
	return symbolSpec{Symbol: "GOLD#", Digits: 2, ExecutionMode: "market", TradeMode: "full",
		fillFlags: 3, orderFlags: 1, MinLots: "0.01", MaxLots: "50", LotStep: "0.01"}
}

func TestMarketOrderValidation(t *testing.T) {
	for _, s := range []string{"1e-2", "-0.01", "NaN", "0.000000001", "184467440737.09551616"} {
		if _, err := lotUnits(s); err == nil {
			t.Fatalf("accepted invalid lots %q", s)
		}
	}
	if n, err := lotUnits("184467440737.09551615"); err != nil || n != math.MaxUint64 {
		t.Fatalf("lost volume precision %d %v", n, err)
	}
	spec := goldOrderSpec()
	if _, err := prepareMarketOrder(spec, "buy", 0); err == nil {
		t.Fatal("accepted zero volume")
	}
	spec.InvestorLogin, spec.TradeMode, spec.orderFlags = true, "short_only", 0
	for _, n := range []uint64{1, 1_000_001, 5_001_000_000} {
		if o, err := prepareMarketOrder(spec, "buy", n); err != nil || o.units != n {
			t.Fatalf("volume %d did not pass through: %+v, %v", n, o, err)
		}
	}
	spec.fillFlags = 1
	if o, err := prepareMarketOrder(spec, "sell", 1_000_000); err != nil || o.Filling != "FOK" || o.fillCode != 0 {
		t.Fatalf("FOK setup: %+v, %v", o, err)
	}
}

func TestSubmitSingleMarketOrder(t *testing.T) {
	for _, tc := range []struct {
		name, status         string
		code                 uint32
		ackFirst, disconnect bool
		positionID           uint64
	}{
		{"filled", "filled", 10009, true, false, 0},
		{"partial before ack", "partially_filled", 10010, false, false, 0},
		{"placed", "placed", 10008, true, false, 0},
		{"rejected", "rejected", 10019, true, false, 0},
		{"lost reply", "unknown", 0, false, true, 0},
		{"targeted close", "filled", 10009, true, false, 9007199254740997},
		{"direct hedge open", "filled", 10009, true, false, 0},
		{"direct hedge close", "filled", 10009, true, false, 9007199254740997},
		{"wrong position echo", "unknown", 0, false, false, 9007199254740997},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block, _ := aes.NewCipher(handshakeKey[:])
			upgrader := websocket.Upgrader{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				conn.SetReadDeadline(time.Now().Add(3 * time.Second))
				_, frame, err := conn.ReadMessage()
				if err != nil {
					t.Error(err)
					return
				}
				req, err := decodeFrame(block, frame)
				if err != nil || len(req) != 4+248 || little.Uint16(req[2:]) != 12 {
					t.Errorf("invalid request size or command: %v", err)
					return
				}
				body := req[4:]
				flags := uint32(2)
				if tc.positionID != 0 {
					flags = 3
				}
				if accountText(body[8:72]) != "GOLD#" || little.Uint32(body[4:]) != 3 || little.Uint64(body[72:]) != 2_000_000 ||
					little.Uint32(body[80:]) != 2 || little.Uint32(body[92:]) != 1 || little.Uint32(body[96:]) != 1 ||
					little.Uint32(body[104:]) != flags || little.Uint64(body[112:]) != 0 || little.Uint64(body[228:]) != tc.positionID {
					t.Error("incorrect market order fields")
					return
				}
				if tc.disconnect {
					return
				}
				push := func(cmd uint16, bytes []byte) {
					reply := make([]byte, 5)
					little.PutUint16(reply[2:], cmd)
					if err := conn.WriteMessage(websocket.BinaryMessage, encodeFrame(block, append(reply, bytes...))); err != nil {
						t.Error(err)
					}
				}
				if tc.ackFirst {
					push(12, make([]byte, 4))
				}
				push(10, nil)
				event := make([]byte, 4+248+128)
				copy(event[4:], body)
				result := event[252:]
				little.PutUint32(result, 10009)
				id := little.Uint32(body)
				little.PutUint32(event[4:], id^1)
				push(19, event)
				little.PutUint32(event[4:], id)
				if tc.name == "wrong position echo" {
					little.PutUint64(event[4+228:], tc.positionID-1)
					push(19, event)
					return
				}
				little.PutUint32(result, 10002)
				push(19, event)
				little.PutUint32(result, tc.code)
				if tc.code == 10009 || tc.code == 10010 {
					little.PutUint64(result[4:], 9007199254740993)
					little.PutUint64(result[12:], 123)
					volume := uint64(2_000_000)
					if tc.code == 10010 {
						volume = 1_000_000
					}
					little.PutUint64(result[20:], volume)
					little.PutUint64(result[28:], math.Float64bits(3735.32))
				}
				push(19, event)
			}))
			defer server.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			session := accountSession{conn: conn, key: handshakeKey[:]}
			order, err := prepareMarketOrder(goldOrderSpec(), "sell", 2_000_000)
			if tc.positionID != 0 {
				target := position{Ticket: tc.positionID, Symbol: "GOLD#", Side: "buy", Lots: "0.02", SnapshotPrice: 3735.32}
				order, err = prepareClose(goldOrderSpec(), target, 0)
			}
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			mux, err := newRequestMux(&session)
			if err != nil {
				t.Fatal(err)
			}
			go mux.read()
			defer mux.stop(ErrClosed)
			var result OrderReport
			if strings.HasPrefix(tc.name, "direct hedge") {
				client := &Client{ctx: ctx, gate: make(chan struct{}, 1)}
				session.mux = mux
				client.rpc.Store(&session)
				result, err = client.SubmitHedge(ctx, goldOrderSpec(), "sell", "0.02", tc.positionID)
			} else {
				result, err = mux.trade(ctx, order, nil)
			}
			wantErr := tc.disconnect || tc.name == "wrong position echo"
			if (err != nil) != wantErr || result.RequestID == 0 || result.Status != tc.status || result.Retcode != tc.code || result.PositionID != tc.positionID {
				t.Fatalf("result %+v, err %v", result, err)
			}
			if tc.code == 10010 && (result.Deal != 9007199254740993 || result.ResultPrice != 3735.32 || result.ResultLots != "0.01") {
				t.Fatalf("incorrect partial fill %+v", result)
			}
		})
	}
}

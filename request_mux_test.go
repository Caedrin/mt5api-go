package mt5

import (
	"context"
	"crypto/aes"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Hold a history response and all order acknowledgements until four cmd=12
// frames have arrived on the very same socket. Then reverse the results.
func TestConcurrentOpenCloseAndHistory(t *testing.T) {
	header, book, directory, record := tradableFundsFixture()
	little.PutUint64(book[4:], 77)
	second := append([]byte(nil), book[4:4+positionSize]...)
	little.PutUint64(second, 88)
	little.PutUint32(second[88:], 1)
	book = append(book[:4+positionSize], second...)
	book = little.AppendUint32(book, 0)
	little.PutUint32(book, 2)
	block, _ := aes.NewCipher(handshakeKey[:])
	firstClose := make(chan struct{})
	historyReceived := make(chan struct{})
	var sessions, writes, positionReads, specReads atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		connection := sessions.Add(1)
		var orders [][]byte
		comments := make(map[string]bool)
		var history bool
		for {
			_, frame, err := ws.ReadMessage()
			if err != nil {
				return
			}
			req, err := decodeFrame(block, frame)
			if err != nil || len(req) < 4 {
				t.Error("invalid request")
				return
			}
			cmd := little.Uint16(req[2:])
			switch cmd {
			case 0:
				sendTestPush(t, ws, cmd, append(make([]byte, 66), handshakeKey[:]...))
			case 28:
				sendTestPush(t, ws, cmd, make([]byte, 168))
			case cmdHeartbeat, cmdLogout:
				sendTestPush(t, ws, cmd, nil)
			case cmdAccount:
				sendTestPush(t, ws, cmd, header)
			case cmdPositions:
				if connection == 1 {
					positionReads.Add(1)
				}
				sendTestPush(t, ws, cmd, book)
			case cmdSymbolDirectory:
				sendTestPush(t, ws, cmd, directory)
			case cmdSymbolSpec:
				if connection == 1 {
					specReads.Add(1)
				}
				sendTestPush(t, ws, cmd, record)
			case cmdHistory:
				history = true
				close(historyReceived)
			case cmdTradeRequest:
				n := writes.Add(1)
				if !history || n > 4 {
					t.Errorf("unexpected trade %d, history on this connection: %v", n, history)
					return
				}
				comment := accountText(req[4+164 : 4+228])
				if comment == "" || comments[comment] {
					t.Errorf("missing or reused client order ID %q", comment)
					return
				}
				comments[comment] = true
				orders = append(orders, req[4:])
				if n == 1 {
					close(firstClose)
				}
				if n != 4 {
					continue
				}
				// A rejection without an ID must not be assigned to a random caller.
				sendTestPush(t, ws, cmd, little.AppendUint32(nil, 10019))
				for i := len(orders) - 1; i >= 0; i-- {
					o := orders[i]
					event := make([]byte, 4+tradeRequestSize+128)
					copy(event[4:], o)
					result := event[4+tradeRequestSize:]
					units := little.Uint64(o[72:])
					retcode := uint32(10009)
					if units == 2000000 {
						retcode = 10019
					}
					little.PutUint32(result, retcode)
					little.PutUint64(result[4:], units+10)
					little.PutUint64(result[12:], units+20)
					little.PutUint64(result[20:], units)
					little.PutUint64(result[28:], math.Float64bits(101))
					sendTestPush(t, ws, cmdTradeResult, event)
				}
				for i := 0; i < 3; i++ {
					sendTestPush(t, ws, cmd, little.AppendUint32(nil, 10008))
				}
				sendTestPush(t, ws, cmdHistory, historyFrame(nil, nil))
			default:
				t.Errorf("unexpected command %d", cmd)
				return
			}
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := Connect(ctx, Config{Server: "Fixture", IP: server.Listener.Addr().String(), Login: 42, Password: "test", MaxQuoteAge: time.Minute,
		OnOrderRequest: func(OrderRequestTrace) { time.Sleep(2 * time.Millisecond) }})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, ok := client.CachedSymbol("GOLD#"); !ok {
		t.Fatal("account snapshot did not preload the held symbol")
	}
	client.invalidateSpecs() // Exercise the cold close before the other orders.
	if err := client.UpdateQuote(Quote{Symbol: "GOLD#", Bid: 100, Ask: 101, At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	historyDone := make(chan error, 1)
	go func() { _, err := client.OrderHistory(ctx, 999, "", ""); historyDone <- err }()
	select {
	case <-historyReceived:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	type outcome struct {
		lots   string
		report OrderReport
		err    error
	}
	results := make(chan outcome, 4)
	closeLots := func(ticket uint64, lots string) {
		r, err := client.ClosePosition(ctx, CloseRequest{PositionID: ticket, Lots: lots})
		results <- outcome{lots, r, err}
	}
	go closeLots(77, "0.70")
	select {
	case <-firstClose:
	case <-ctx.Done():
		t.Fatal("history blocked first close")
	}
	go closeLots(88, "0.10")
	for i, side := range []string{"buy", "sell"} {
		lots := []string{"0.01", "0.02"}[i]
		go func() {
			r, err := client.PlaceMarketOrder(ctx, MarketOrderRequest{Symbol: "GOLD#", Side: side, Lots: lots})
			results <- outcome{lots, r, err}
		}()
	}
	seen := map[uint32]bool{}
	for i := 0; i < 4; i++ {
		select {
		case v := <-results:
			units, _ := lotUnits(v.lots)
			want := "filled"
			if v.lots == "0.02" {
				want = "rejected"
			}
			wantPosition := map[string]uint64{"0.70": 77, "0.10": 88}[v.lots]
			if v.err != nil || v.report.PositionID != wantPosition || v.report.Status != want || v.report.Order != units+20 || v.report.RequestID == 0 || seen[v.report.RequestID] {
				t.Fatalf("%s: %+v, %v", v.lots, v.report, v.err)
			}
			seen[v.report.RequestID] = true
			timing := v.report.WireTiming
			if timing == nil || timing.SentAt.IsZero() || !timing.Written || !timing.Confirmed || timing.PreflightMS < 0 || timing.WriterWaitMS < 0 || timing.RequestHookMS < 1 || timing.SubmitMS < 0 || timing.ConfirmMS < 0 || timing.AcceptedMS != nil {
				t.Fatalf("unexpected timing for overlapping requests: %+v", timing)
			}
			if v.report.ResponseMS == nil || *v.report.ResponseMS < 0 {
				t.Fatalf("missing response timing for %s", v.lots)
			}
		case <-ctx.Done():
			t.Fatal("orders queued behind an acknowledgement or result")
		}
	}
	if err := <-historyDone; err != nil {
		t.Fatal(err)
	}
	if sessions.Load() != 2 || writes.Load() != 4 {
		t.Fatalf("sessions=%d, submissions=%d", sessions.Load(), writes.Load())
	}
	if positionReads.Load() != 2 || specReads.Load() != 1 {
		t.Fatalf("trading socket position reads=%d, spec reads=%d", positionReads.Load(), specReads.Load())
	}
}

func TestTradeMeasuresWriterTimeout(t *testing.T) {
	m := &requestMux{writeGate: make(chan struct{}, 1), done: make(chan struct{})}
	m.writeGate <- struct{}{}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	report, err := m.trade(ctx, marketOrder{}, nil)
	timing := report.WireTiming
	if !errors.Is(err, context.DeadlineExceeded) || timing == nil || timing.WriterWaitMS < 5 || timing.Written || timing.Confirmed || !timing.SentAt.IsZero() {
		t.Fatalf("writer timeout: timing=%+v, err=%v", timing, err)
	}
}

func TestTradeLatencyUsesFirstAttributableReply(t *testing.T) {
	sent := time.Now()
	for _, overlap := range []bool{false, true} {
		order := marketOrder{Symbol: "GOLD#", units: 1000000}
		p := &pendingOrder{sentAt: sent, done: make(chan struct{}), report: OrderReport{marketOrder: order}}
		m := &requestMux{orders: map[uint32]*pendingOrder{1: p}, ackCount: 1, soleAck: 1}
		want := 12.5
		if overlap {
			m.ackCount, m.soleAck = 2, 0
			want = 40
		}
		m.dispatch(cmdTradeRequest, 0, little.AppendUint32(nil, 10008), sent.Add(12500*time.Microsecond))
		event := make([]byte, 4+tradeRequestSize+128)
		copy(event[4:], order.payload(1))
		m.dispatch(cmdTradeResult, 0, event, sent.Add(40*time.Millisecond))
		little.PutUint32(event[4+tradeRequestSize:], retcodeRequestAccepted)
		m.dispatch(cmdTradeResult, 0, event, sent.Add(62*time.Millisecond))
		little.PutUint32(event[4+tradeRequestSize:], 10009)
		m.dispatch(cmdTradeResult, 0, event, sent.Add(95*time.Millisecond))
		if p.acceptedMS == nil || *p.acceptedMS != 62 || p.resultAt.Sub(sent) != 95*time.Millisecond {
			t.Fatalf("incorrect acknowledgement or final result for overlap=%v", overlap)
		}
		if p.err != nil || p.report.ResponseMS == nil || *p.report.ResponseMS != want {
			t.Fatalf("overlap=%v: report=%+v err=%v want=%v ms", overlap, p.report, p.err, want)
		}
	}
}

func TestConcurrentDisconnectKeepsRequestIDs(t *testing.T) {
	block, _ := aes.NewCipher(handshakeKey[:])
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		for i := 0; i < 2; i++ {
			_, frame, err := ws.ReadMessage()
			if err != nil {
				return
			}
			req, err := decodeFrame(block, frame)
			if err != nil || little.Uint16(req[2:]) != cmdTradeRequest {
				t.Error("unexpected outbound frame")
				return
			}
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ws, _, err := websocket.DefaultDialer.DialContext(ctx, "ws"+server.URL[4:], nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &accountSession{conn: ws, key: handshakeKey[:]}
	s.mux, err = newRequestMux(s)
	if err != nil {
		t.Fatal(err)
	}
	go s.mux.read()
	defer s.mux.stop(ErrClosed)
	c := Client{quotes: map[string]Quote{"GOLD#": {At: time.Now(), Bid: 100, Ask: 101}}, maxAge: time.Minute}
	type outcome struct {
		r   OrderReport
		err error
	}
	outcomes := make(chan outcome, 2)
	for _, side := range []string{"buy", "sell"} {
		order, err := prepareMarketOrder(goldOrderSpec(), side, 1000000)
		if err != nil {
			t.Fatal(err)
		}
		go func() { r, err := c.submit(ctx, s, order, time.Now()); outcomes <- outcome{r, err} }()
	}
	ids := map[uint32]bool{}
	for i := 0; i < 2; i++ {
		v := <-outcomes
		if !errors.Is(v.err, ErrOrderUnknown) || v.r.Status != "unknown" || v.r.RequestID == 0 || ids[v.r.RequestID] {
			t.Fatalf("%+v %v", v.r, v.err)
		}
		ids[v.r.RequestID] = true
	}
}

package mt5

import (
	"context"
	"crypto/aes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestSDKNodeRanking(t *testing.T) {
	var calls atomic.Int32
	got, err := rankEndpoints(context.Background(), []endpoint{{address: "slow"}, {address: "down"}, {address: "fast"}}, func(_ context.Context, address string) (time.Duration, error) {
		calls.Add(1)
		switch address {
		case "slow":
			return 2 * time.Second, nil
		case "fast":
			return time.Millisecond, nil
		}
		return 0, io.EOF
	})
	if err != nil || calls.Load() != 3 || len(got) != 2 || got[0].address != "fast" || got[1].address != "slow" {
		t.Fatalf("%v, %v", got, err)
	}
}

func TestSDKPreferredNode(t *testing.T) {
	for _, tc := range []struct {
		mode        string
		wantQueries int32
	}{{"available", 0}, {"unavailable", 1}, {"rejected", 0}} {
		t.Run(tc.mode, func(t *testing.T) {
			block, _ := aes.NewCipher(handshakeKey[:])
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer c.Close()
				for _, cmd := range []uint16{0, 28} {
					_, frame, err := c.ReadMessage()
					if err != nil {
						return
					}
					req, err := decodeFrame(block, frame)
					if err != nil || len(req) < 4 || little.Uint16(req[2:]) != cmd {
						t.Error("unexpected login sequence")
						return
					}
					if cmd == 0 {
						sendTestPush(t, c, cmd, append(make([]byte, 66), handshakeKey[:]...))
						continue
					}
					if len(req) != 4+912 {
						t.Error("unexpected login packet length")
						return
					}
					if got := accountText(req[4+480 : 4+736]); got != "" {
						t.Errorf("login referrer host = %q, want empty", got)
					}
					header := make([]byte, 5+168)
					little.PutUint16(header[2:], 28)
					if tc.mode == "rejected" {
						header[4] = 5
					}
					if err := c.WriteMessage(websocket.BinaryMessage, encodeFrame(block, header)); err != nil {
						t.Error(err)
					}
				}
			})
			good := httptest.NewTLSServer(handler)
			defer good.Close()
			bad := httptest.NewTLSServer(http.NotFoundHandler())
			defer bad.Close()
			pref := good.Listener.Addr().String()
			if tc.mode == "unavailable" {
				pref = bad.Listener.Addr().String()
			}
			var calls atomic.Int32
			directory := &http.Client{Transport: directoryTransport(func(req *http.Request) (*http.Response, error) {
				calls.Add(1)
				if req.URL.Query().Get("company") != "Fixture" {
					t.Fatal("directory lookup used wrong server")
				}
				data := fmt.Sprintf(`[{"results":[{"name":"Fixture","access":[%q,%q]}]}]`, pref, good.Listener.Addr().String())
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(data))}, nil
			})}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			s, err := login(ctx, "Fixture", pref, 42, "test", directory, websocket.DefaultDialer)
			if s != nil {
				defer s.conn.Close()
			}
			if tc.mode == "rejected" {
				if !errors.Is(err, ErrLoginRejected) {
					t.Fatal(err)
				}
			} else if err != nil {
				t.Fatal(err)
			} else if s.endpoint != good.Listener.Addr().String() {
				t.Fatalf("authenticated endpoint = %q, want %s", s.endpoint, good.Listener.Addr())
			}
			if calls.Load() != tc.wantQueries {
				t.Errorf("directory calls %d", calls.Load())
			}
		})
	}
}

func TestTradingEndpointFollowsLiveRequestSession(t *testing.T) {
	c := &Client{ctx: context.Background()}
	for _, endpoint := range []string{"192.0.2.1:443", "[2001:db8::1]:1950"} {
		s := &accountSession{endpoint: endpoint, mux: &requestMux{done: make(chan struct{})}}
		c.rpc.Store(s)
		if got := c.TradingEndpoint(); got != endpoint {
			t.Fatalf("endpoint = %q, want %q", got, endpoint)
		}
		close(s.mux.done)
		if got := c.TradingEndpoint(); got != "" {
			t.Fatalf("closed session still reports %q", got)
		}
	}
}

func TestSDKExternalAccountStream(t *testing.T) {
	header, book, directory, record := tradableFundsFixture()
	little.PutUint64(book[4:], 42)
	var submissions atomic.Int32
	var requestPriceBits atomic.Uint64
	var requestSide atomic.Uint32
	var shortPosition atomic.Bool
	traces := make(chan OrderRequestTrace, 8)
	block, _ := aes.NewCipher(handshakeKey[:])
	var connections atomic.Int32
	var logouts atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		id := connections.Add(1)
		header := slices.Clone(header)
		if id >= 3 {
			little.PutUint64(header[9:], math.Float64bits(2000))
		}
		for {
			_, frame, err := c.ReadMessage()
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
				sendTestPush(t, c, cmd, append(make([]byte, 66), handshakeKey[:]...))
			case 28:
				sendTestPush(t, c, cmd, make([]byte, 168))
			case cmdAccount:
				sendTestPush(t, c, cmd, header)
			case cmdPositions:
				reply := slices.Clone(book)
				if shortPosition.Load() {
					little.PutUint32(reply[4+88:], 1)
				}
				sendTestPush(t, c, cmd, reply)
			case cmdSymbolDirectory:
				sendTestPush(t, c, cmd, directory)
			case cmdSymbolSpec:
				sendTestPush(t, c, cmd, record)
				if id == 2 {
					// Simulate losing the account connection immediately after the first full snapshot.
					return
				}
			case cmdTradeRequest:
				body := req[4:]
				select {
				case tr := <-traces:
					if tr.RequestID != little.Uint32(body) || tr.Action != little.Uint32(body[4:]) ||
						tr.Symbol != accountText(body[8:72]) || tr.VolumeUnits != little.Uint64(body[72:]) ||
						tr.Digits != little.Uint32(body[80:]) || tr.SideCode != little.Uint32(body[92:]) ||
						tr.FillCode != little.Uint32(body[96:]) || tr.Flags != little.Uint32(body[104:]) ||
						math.Float64bits(tr.RequestPrice) != little.Uint64(body[112:]) ||
						tr.ClientOrderID != accountText(body[164:228]) || tr.PositionID != little.Uint64(body[228:]) ||
						tr.Execution != "market" || tr.Filling != "IOC" || tr.FillFlags != fillFlagIOC {
						t.Errorf("order trace disagrees with trade frame: %+v", tr)
					}
				default:
					t.Error("trade reached server without a prior trace")
				}
				requestPriceBits.Store(little.Uint64(req[4+112:]))
				requestSide.Store(little.Uint32(req[4+92:]))
				submissions.Add(1)
				sendTestPush(t, c, cmd, little.AppendUint32(nil, 10008))
				event := make([]byte, 4+tradeRequestSize+128)
				copy(event[4:], req[4:])
				result := event[4+tradeRequestSize:]
				little.PutUint32(result, 10009)
				little.PutUint64(result[4:], 99)
				little.PutUint64(result[12:], 88)
				little.PutUint64(result[20:], 1000000)
				little.PutUint64(result[28:], math.Float64bits(105))
				sendTestPush(t, c, cmdTradeResult, event)
			case cmdLogout:
				logouts.Add(1)
				sendTestPush(t, c, cmd, nil)
			case cmdHeartbeat:
				sendTestPush(t, c, cmd, nil)
			default:
				t.Errorf("unexpected MT5 command %d (external feed mode)", cmd)
				return
			}
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	c, err := Connect(ctx, Config{Server: "Fixture", IP: server.Listener.Addr().String(), Login: 42, Password: "test", MaxQuoteAge: time.Minute, OnOrderRequest: func(r OrderRequestTrace) { traces <- r }})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ch := c.WatchAccount(ctx)
	for {
		select {
		case <-ctx.Done():
			t.Fatal("account connection did not recover")
		case a := <-ch:
			if a.Synced && a.Balance == 2000 {
				goto connected
			}
		}
	}
connected:
	if names, err := c.Symbols(ctx); err != nil || !slices.Equal(names, []string{"GOLD#"}) {
		t.Fatalf("unexpected symbol directory: %v, %v", names, err)
	}
	before := c.Account()
	if !slices.Equal(before.MissingQuotes, []string{"GOLD#"}) {
		t.Fatal(before)
	}
	q := Quote{Symbol: "GOLD#", Bid: 103, Ask: 105, At: time.Now()}
	if err = c.UpdateQuote(q); err != nil {
		t.Fatal(err)
	}
	got := c.Account()
	if got.Equity != 2003 || len(got.MissingQuotes) != 0 || got.Positions[0].Profit != 3 {
		t.Fatal(got)
	}
	got.Positions[0].Profit = -999
	if c.Account().Positions[0].Profit != 3 {
		t.Fatal("mutable internal position exposed")
	}
	old := q
	old.At = old.At.Add(-time.Second)
	old.Bid = 80
	if err = c.UpdateQuote(old); err != nil || c.Account().Equity != 2003 {
		t.Fatal("out of order quote")
	}
	request := MarketOrderRequest{Symbol: q.Symbol, Side: "buy", Lots: "0.01"}
	report, err := c.PlaceMarketOrder(ctx, request)
	if err != nil || report.Status != "filled" || report.Order != 88 || report.Deal != 99 || report.ResultPrice != 105 || report.ResultLots != "0.01" {
		t.Fatalf("SDK report %+v, %v", report, err)
	}
	c.InvalidateQuotes()
	if s := c.Account(); s.Equity != 2000 || len(s.MissingQuotes) != 1 {
		t.Fatal(s)
	}
	if report, err = c.PlaceMarketOrder(ctx, request); err != nil || report.Status != "filled" || submissions.Load() != 2 || requestPriceBits.Load() != 0 {
		t.Fatalf("unquoted market entry: %+v, %v, request price %v", report, err, math.Float64frombits(requestPriceBits.Load()))
	}
	closeRequest := CloseRequest{PositionID: before.Positions[0].Ticket, Lots: "0.01"}
	if report, err = c.ClosePosition(ctx, closeRequest); err != nil || report.Status != "filled" || submissions.Load() != 3 || requestPriceBits.Load() != 0 || requestSide.Load() != 1 {
		t.Fatalf("market close without a quote: %+v, %v, request price %v", report, err, math.Float64frombits(requestPriceBits.Load()))
	}
	q.At = time.Now()
	if !t.Run("close while valuation is blocked", func(t *testing.T) {
		updated := make(chan error, 1)
		func() {
			c.valuationMu.Lock()
			defer c.valuationMu.Unlock()
			go func() { updated <- c.UpdateQuote(q) }()
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for {
				c.mu.Lock()
				stored := c.quotes[q.Symbol].At.Equal(q.At)
				c.mu.Unlock()
				if stored {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("quote was not stored before valuation")
				case <-tick.C:
				}
			}
			report, err := c.ClosePosition(ctx, closeRequest)
			if err != nil || report.Status != "filled" || submissions.Load() != 4 || requestPriceBits.Load() != 0 {
				t.Fatalf("market close with fresh quote: %+v, %v, request price %v", report, err, math.Float64frombits(requestPriceBits.Load()))
			}
		}()
		if err := <-updated; err != nil {
			t.Fatal(err)
		}
		if got := c.Account(); got.Equity != 2003 || len(got.MissingQuotes) != 0 {
			t.Fatal(got)
		}
	}) {
		return
	}
	shortPosition.Store(true)
	q.Bid, q.Ask, q.At = 106, 108, time.Now()
	if err = c.UpdateQuote(q); err != nil {
		t.Fatal(err)
	}
	if report, err = c.ClosePosition(ctx, closeRequest); err != nil || report.Status != "filled" || submissions.Load() != 5 || requestPriceBits.Load() != 0 || requestSide.Load() != 0 {
		t.Fatalf("close short with a fresh quote: %+v, %v, request price %v", report, err, math.Float64frombits(requestPriceBits.Load()))
	}
	// Simulate a cached quote aging out before the quote monitor runs.
	stale := q
	stale.At = time.Now().Add(-2 * time.Minute)
	c.mu.Lock()
	c.quotes[stale.Symbol] = stale
	c.mu.Unlock()
	if report, err = c.ClosePosition(ctx, closeRequest); err != nil || report.Status != "filled" || submissions.Load() != 6 || requestPriceBits.Load() != 0 {
		t.Fatalf("unpriced close with a stale quote: %+v, %v, request price %v", report, err, math.Float64frombits(requestPriceBits.Load()))
	}
	spec := goldOrderSpec()
	spec.fillFlags = fillFlagIOC
	if report, err = c.SubmitHedgeWithID(ctx, spec, "buy", "0.01", closeRequest.PositionID, "hedge-close"); err != nil || report.Status != "filled" || submissions.Load() != 7 || requestPriceBits.Load() != 0 {
		t.Fatalf("unpriced hedge close: %+v, %v, request price %v", report, err, math.Float64frombits(requestPriceBits.Load()))
	}
	price := 109.123456789
	const roundedPrice = 109.12345679
	closeRequest.RequestPrice = &price
	if report, err = c.ClosePosition(ctx, closeRequest); err != nil || report.Status != "filled" || submissions.Load() != 8 || requestPriceBits.Load() != math.Float64bits(roundedPrice) {
		t.Fatalf("close with caller price: %+v, %v, request price %v", report, err, math.Float64frombits(requestPriceBits.Load()))
	}
	if report, err = c.SubmitHedgeWithPrice(ctx, spec, "buy", "0.01", closeRequest.PositionID, "priced-hedge-close", price); err != nil || report.Status != "filled" || submissions.Load() != 9 || requestPriceBits.Load() != math.Float64bits(roundedPrice) {
		t.Fatalf("hedge close with caller price: %+v, %v, request price %v", report, err, math.Float64frombits(requestPriceBits.Load()))
	}
	price = 0
	if report, err = c.ClosePosition(ctx, closeRequest); err != nil || report.Status != "filled" || submissions.Load() != 10 || requestPriceBits.Load() != 0 {
		t.Fatalf("close with explicit zero price: %+v, %v, request price %v", report, err, math.Float64frombits(requestPriceBits.Load()))
	}
	for _, invalidPrice := range []float64{-1, math.NaN(), math.Inf(1)} {
		closeRequest.RequestPrice = &invalidPrice
		if _, err = c.ClosePosition(ctx, closeRequest); err == nil {
			t.Fatalf("close accepted invalid price %v", invalidPrice)
		}
		if _, err = c.SubmitHedgeWithPrice(ctx, spec, "buy", "0.01", closeRequest.PositionID, "", invalidPrice); err == nil {
			t.Fatalf("hedge close accepted invalid price %v", invalidPrice)
		}
	}
	if submissions.Load() != 10 {
		t.Fatal("sent a close with an invalid price")
	}
	if _, err = c.ClosePosition(ctx, CloseRequest{PositionID: 1, Lots: "0"}); err == nil {
		t.Fatal("zero lots silently closed entire position")
	}
	if len(traces) != 0 {
		t.Fatal("trace emitted for an order that was not sent")
	}
	if err := c.Close(); err != nil || logouts.Load() != 1 {
		t.Fatalf("expected one terminal logout, got %d, %v", logouts.Load(), err)
	}
}

func tradableFundsFixture() (header, book, directory, record []byte) {
	header, book, directory, record = sdkFundsFixture()
	group := record[4+1536:]
	for offset, value := range map[int]uint32{264: 4, 276: 2, 280: fillFlagIOC, 288: orderFlagMarket} {
		little.PutUint32(group[offset:], value)
	}
	for offset, value := range map[int]uint64{336: 1000000, 344: 100000000, 352: 1000000} {
		little.PutUint64(group[offset:], value)
	}
	return
}

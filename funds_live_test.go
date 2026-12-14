package mt5

import (
	"bytes"
	"context"
	"crypto/aes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func fundsTick(id, ms, mask uint32, bid, ask float64) []byte {
	row := make([]byte, 50)
	little.PutUint32(row, id)
	little.PutUint32(row[4:], 100)
	little.PutUint32(row[8:], mask)
	little.PutUint32(row[44:], ms)
	little.PutUint64(row[12:], math.Float64bits(bid))
	little.PutUint64(row[20:], math.Float64bits(ask))
	return row
}

func TestAccountMonitorAcrossOpenReconnectAndClose(t *testing.T) {
	header, book, directory, record := sdkFundsFixture()

	var connections atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		attempt := connections.Add(1)
		if attempt > 2 {
			t.Error("unexpected extra connection")
			return
		}
		sessionKey := bytes.Repeat([]byte{byte(attempt)}, 32)
		block, _ := aes.NewCipher(handshakeKey[:])
		resumed := attempt == 2
		id := uint32(7)
		header, book, directory, record := bytes.Clone(header), bytes.Clone(book), bytes.Clone(directory), bytes.Clone(record)
		if resumed {
			// A different position replaced GOLD# while offline. Its snapshot
			// has the same account totals, so only the following tick emits.
			id = 19
			putSymbolText(book[4+24:], "OTHER")
			putSymbolText(directory[4:], "OTHER")
			putSymbolText(record[4:], "OTHER")
			little.PutUint32(directory[4+196:], id)
			little.PutUint32(record[4+1412:], id)
			little.PutUint64(book[4+100:], math.Float64bits(102))
			little.PutUint64(book[4+132:], math.Float64bits(2))
		}
		c.SetReadDeadline(time.Now().Add(4 * time.Second))
		send := func(cmd uint16, body []byte) {
			msg := make([]byte, 5)
			little.PutUint16(msg[2:], cmd)
			if err := c.WriteMessage(websocket.BinaryMessage, encodeFrame(block, append(msg, body...))); err != nil {
				t.Error(err)
			}
		}
		var stage int
		if resumed {
			stage = 1
		}
		var configChanged bool
		for {
			_, frame, err := c.ReadMessage()
			if err != nil {
				t.Error(err)
				return
			}
			req, err := decodeFrame(block, frame)
			if err != nil || len(req) < 4 {
				t.Errorf("invalid request: %v", err)
				return
			}
			cmd := little.Uint16(req[2:])
			switch cmd {
			case 0:
				wantToken := bytes.Repeat([]byte{byte(attempt - 1)}, 64)
				if !bytes.Equal(req[4:], wantToken) {
					t.Errorf("handshake %d did not send the expected resume token", attempt)
				}
				token := bytes.Repeat([]byte{byte(attempt)}, 64)
				send(cmd, append(append(make([]byte, 2), token...), sessionKey...))
				block, _ = aes.NewCipher(sessionKey)
			case 28:
				if got := little.Uint64(req[4+904:]); got != uint64(attempt-1) {
					t.Errorf("login %d previous session ID = %d", attempt, got)
				}
				if resumed && (!bytes.Equal(req[4+744:4+904], bytes.Repeat([]byte{1}, 160)) || accountText(req[4+4:4+68]) != "") {
					t.Error("reconnect did not use the saved credential")
				}
				reply := make([]byte, 168)
				copy(reply, bytes.Repeat([]byte{byte(attempt)}, 160))
				little.PutUint64(reply[160:], uint64(attempt))
				send(cmd, reply)
			case cmdHeartbeat:
				send(cmd, nil)
			case cmdAccount:
				if stage >= 2 {
					little.PutUint64(header[9:], math.Float64bits(1002))
				}
				send(cmd, header)
			case cmdPositions:
				if stage == 1 {
					send(cmd, book)
				} else {
					send(cmd, make([]byte, 8))
					switch stage {
					case 0: // A new position arrives on an initially idle connection.
						stage = 1
						send(cmdTradePush, nil)
					case 2: // After the close, ignore stale ticks and keep reading account pushes.
						stage = 3
						send(cmdTick, fundsTick(7, 5, 1, 9999, 0))
						send(cmdAccountUpdate, nil)
					case 3:
						c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "end test"), time.Now().Add(time.Second))
						return
					}
				}
			case cmdSymbolDirectory:
				if resumed {
					send(cmd, directory)
					continue
				}
				if !configChanged {
					// A settings change after cmd=4 invalidates this snapshot.
					// The buffered tick from that refresh must never be printed.
					send(cmdTick, fundsTick(7, 1, 1, 9000, 0))
					send(cmdAccountUpdate, nil)
					configChanged = true
				}
				// A quote interleaved with a reply during a book refresh.
				send(cmdTick, fundsTick(7, 1, 1, 10100, 0))
				send(cmd, directory)
			case cmdSymbolSpec:
				send(cmd, record)
			case cmdSubscribe:
				if stage != 1 || !bytes.Equal(req[4:], symbolIDsPayload([]uint32{id})) {
					t.Errorf("stage %d: wrong subscription %x", stage, req[4:])
					return
				}
				send(cmd, nil)
				if resumed {
					send(cmdTick, fundsTick(7, 5, 1, 9000, 0))
					send(cmdTick, fundsTick(id, 5, 1, 10300, 0))
					stage = 2
					send(cmdTradePush, nil)
					continue
				}
				batch := fundsTick(7, 2, 1, 10100, 0)                  // duplicate
				batch = append(batch, fundsTick(7, 3, 2, 0, 10300)...) // ask only
				batch = append(batch, fundsTick(7, 4, 1, 10200, 0)...)
				batch = append(batch, fundsTick(7, 1, 1, 9900, 0)...) // stale
				send(cmdTick, batch)
				return // sever the first socket without a WebSocket close frame
			default:
				t.Errorf("unexpected request %d", cmd)
				return
			}
		}
	}))
	defer server.Close()
	dialer := websocket.Dialer{TLSClientConfig: server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()}
	dirClient := &http.Client{Transport: directoryTransport(func(*http.Request) (*http.Response, error) {
		body := fmt.Sprintf(`[{"results":[{"name":"test","access":[%q]}]}]`, strings.TrimPrefix(server.URL, "https://"))
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	connect := func(ctx context.Context) (*accountSession, error) {
		return login(ctx, "test", "", 123, "pw", dirClient, &dialer)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var out bytes.Buffer
	err := monitorFunds(ctx, connect, &out, io.Discard)
	var closeErr *websocket.CloseError
	if connections.Load() != 2 || !errors.As(err, &closeErr) || closeErr.Code != websocket.ClosePolicyViolation {
		t.Fatalf("expected reconnect followed by terminal close, got %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	want := [][4]float64{{1000, 0, 1000, 0}, {1000, 10, 990, 10000}, {1001, 10, 991, 10010}, {1002, 10, 992, 10020}, {1003, 10, 993, 10030}, {1002, 0, 1002, 0}}
	if len(lines) != len(want) {
		t.Fatalf("unexpected sequence: %s", out.String())
	}
	for i, line := range lines {
		var got fundsLine
		if err := json.Unmarshal([]byte(line), &got); err != nil {
			t.Fatal(err)
		}
		if got.Currency != "USD" || got.Equity != want[i][0] || got.Margin != want[i][1] || got.FreeMargin != want[i][2] || (got.Level == nil) != (got.Margin == 0) || got.Level != nil && *got.Level != want[i][3] {
			t.Fatal(i, line)
		}
	}
}

func TestFundsConversionPathViaUSD(t *testing.T) {
	names := []string{"GBPUSD", "GBPUSD#", "CADUSD#"}
	dir := make([]byte, 4+len(names)*symbolDirectorySize)
	little.PutUint32(dir, uint32(len(names)))
	for i, name := range names {
		putSymbolText(dir[4+i*symbolDirectorySize:], name)
	}
	spec := symbolSpec{Symbol: "EURGBP#", ProfitCurrency: "GBP"}
	got, err := conversionPath(dir, spec, "CAD")
	if err != nil || len(got) != 2 || got[0] != (fxLeg{symbol: "GBPUSD#"}) || got[1] != (fxLeg{symbol: "CADUSD#", inverse: true}) {
		t.Fatal(got, err)
	}
}

func TestFundsReconnectErrors(t *testing.T) {
	for _, tc := range []struct {
		err   error
		retry bool
	}{
		{fmt.Errorf("read: %w", io.ErrUnexpectedEOF), true},
		{fmt.Errorf("dial: %w", &terminalHTTPStatus{503, "503 Service Unavailable"}), true},
		{fmt.Errorf("dial: %w", &terminalHTTPStatus{403, "403 Forbidden"}), false},
		{errors.New("账号登录失败: 命令 28 被服务器拒绝，返回码 5"), false},
		{fmt.Errorf("%w: %w", errStreamOutput, io.EOF), false},
		{context.Canceled, false},
	} {
		if got := retryStreamConnection(tc.err); got != tc.retry {
			t.Errorf("%v: retry=%v", tc.err, got)
		}
	}
}

func TestFundsCancelDuringReconnectWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The first retry log signals that the failed dial has returned.
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	done := make(chan error, 1)
	var attempts atomic.Int32
	go func() {
		done <- monitorFunds(ctx, func(context.Context) (*accountSession, error) {
			attempts.Add(1)
			return nil, io.EOF
		}, io.Discard, w)
	}()
	if _, err := r.Read(make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || attempts.Load() != 1 {
			t.Fatal(err, attempts.Load())
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("cancellation did not interrupt backoff")
	}
}

func TestFundsConversionAndSellTicks(t *testing.T) {
	asset := symbolSpec{ID: 7, Symbol: "S", Digits: 2, profitDigits: 2, margin: marginSpec{mode: 2}}
	fx := symbolSpec{ID: 10, Symbol: "USDJPY", Digits: 2}
	assetQ, fxQ := &watchedQuote{spec: asset}, &watchedQuote{spec: fx}
	l := liveFunds{account: accountInfo{Digits: 2}, book: exposure{Positions: []position{{Symbol: "S", Side: "sell", Lots: "1", OpenPrice: 200, contractSize: 100}}},
		quotes: map[string]*watchedQuote{"S": assetQ, "USDJPY": fxQ}, byID: map[uint32]*watchedQuote{7: assetQ, 10: fxQ}, paths: map[string][]fxLeg{"S": {{symbol: "USDJPY", inverse: true}}}}
	var profits []float64
	emit := func() error { profits = append(profits, l.book.Profit); return nil }
	for _, row := range [][]byte{fundsTick(7, 1, 3, 19500, 19600), fundsTick(10, 1, 3, 10000, 10100), fundsTick(7, 2, 1, 19400, 0), fundsTick(10, 2, 1, 8000, 0), fundsTick(7, 3, 2, 0, 20101)} {
		if err := l.onQuotes(cmdTick, row, emit); err != nil {
			t.Fatal(err)
		}
	}
	if len(profits) != 3 || profits[0] != 4 || profits[1] != 5 || profits[2] != -1 {
		t.Fatal(profits)
	}
}

func sdkFundsFixture() (header, book, directory, record []byte) {
	header = make([]byte, 816)
	putSymbolText(header[25:], "USD")
	little.PutUint64(header[9:], math.Float64bits(1000))
	little.PutUint32(header[89:], 2)
	little.PutUint32(header[93:], 10)
	little.PutUint32(header[744:], 2)
	little.PutUint32(header[748:], 1)
	book = make([]byte, 4+positionSize+4)
	little.PutUint32(book, 1)
	pos := book[4:]
	putSymbolText(pos[24:], "GOLD#")
	little.PutUint64(pos[92:], math.Float64bits(100))
	little.PutUint64(pos[100:], math.Float64bits(100))
	little.PutUint64(pos[124:], 100000000)
	little.PutUint64(pos[252:], math.Float64bits(1))
	directory = make([]byte, 4+symbolDirectorySize)
	little.PutUint32(directory, 1)
	putSymbolText(directory[4:], "GOLD#")
	little.PutUint32(directory[4+196:], 7)
	record = make([]byte, 4+symbolSpecSize)
	little.PutUint32(record, 1)
	r := record[4:]
	putSymbolText(r, "GOLD#")
	putSymbolText(r[1308:], "USD")
	putSymbolText(r[1340:], "USD")
	little.PutUint32(r[1376:], 2)
	little.PutUint32(r[1392:], 2)
	little.PutUint32(r[1412:], 7)
	little.PutUint64(r[1456:], math.Float64bits(1))
	little.PutUint32(r[1468:], 4)
	little.PutUint64(r[1536+388:], math.Float64bits(1))

	return
}

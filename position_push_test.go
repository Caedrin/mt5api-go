package mt5

import (
	"context"
	"crypto/aes"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Exercise both independent sockets using a server that keeps returning the
// original cmd=4 book even after an explicit partial/full position update.
func TestPositionPushDuringStaleQuery(t *testing.T) {
	for _, source := range []string{"rpc", "account"} {
		t.Run(source, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			header, book, directory, spec := tradableFundsFixture()
			little.PutUint64(book[4:], 42)
			block, _ := aes.NewCipher(handshakeKey[:])
			var sockets atomic.Int32
			var stage atomic.Int32
			var account atomic.Pointer[websocket.Conn]
			var writes sync.Mutex
			send := func(c *websocket.Conn, cmd uint16, body []byte) {
				writes.Lock()
				defer writes.Unlock()
				sendTestPush(t, c, cmd, body)
			}
			releaseReply := make(chan struct{}, 1)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer c.Close()
				id := sockets.Add(1)
				if id == 2 {
					account.Store(c)
				}
				for {
					_, frame, err := c.ReadMessage()
					if err != nil {
						return
					}
					req, err := decodeFrame(block, frame)
					if err != nil {
						t.Error(err)
						return
					}
					cmd := little.Uint16(req[2:])
					switch cmd {
					case 0:
						send(c, cmd, append(make([]byte, 66), handshakeKey[:]...))
					case 28:
						send(c, cmd, make([]byte, 168))
					case cmdAccount:
						send(c, cmd, header)
					case cmdPositions:
						if id == 1 {
							n := stage.Add(1)
							if n <= 2 {
								units := uint64(500000)
								if n == 2 {
									units = 0
								}
								event := positionEvent(book, units, uint64(n))
								target := c
								if source == "account" {
									target = account.Load()
								}
								send(target, cmdTradePush, event)
								// The account refresh proves the reader processed the push
								// before we release the already outstanding snapshot.
								select {
								case <-releaseReply:
								case <-ctx.Done():
									return
								}
							}
						}
						send(c, cmd, book)
					case cmdSymbolDirectory:
						send(c, cmd, directory)
					case cmdSymbolSpec:
						send(c, cmd, spec)
					case cmdHeartbeat, cmdLogout:
						send(c, cmd, nil)
					default:
						t.Errorf("unexpected command %d", cmd)
						return
					}
				}
			}))
			defer server.Close()
			c, err := Connect(ctx, Config{Server: "Fixture", IP: server.Listener.Addr().String(), Login: 42, Password: "test"})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			events := c.WatchAccount(ctx)
			for i, want := range []string{"0.005", "", ""} {
				type result struct {
					rows []Position
					err  error
				}
				resultCh := make(chan result, 1)
				go func() { rows, err := c.Positions(ctx); resultCh <- result{rows, err} }()
				if i < 2 {
					for {
						select {
						case a := <-events:
							if !a.Synced || !positionIs(a.Positions, want) {
								continue
							}
						case <-ctx.Done():
							t.Fatal("account snapshot failed to converge")
						}
						break
					}
					releaseReply <- struct{}{}
				}
				got := <-resultCh
				if got.err != nil || !positionIs(got.rows, want) {
					t.Fatalf("read %d: %+v %v", i, got.rows, got.err)
				}

			}
			if sockets.Load() != 2 {
				t.Fatal("unexpected reconnect", sockets.Load())
			}
		})
	}
}

func positionIs(rows []Position, want string) bool {
	if want == "" {
		return len(rows) == 0
	}
	return len(rows) == 1 && rows[0].Ticket == 42 && rows[0].Lots.String() == want
}
func positionEvent(book []byte, units, deal uint64) []byte {
	event := tradeFixture(0, fillFixture(deal, 1))
	row := event[12+dealSize : 12+dealSize+positionSize]
	copy(row, book[4:4+positionSize])
	little.PutUint64(row[124:], units)
	return event
}

func TestPositionPushValidationAndIndependentAcknowledgement(t *testing.T) {
	var feed positionFeed
	rpc := feed.attach(&accountSession{})
	stream := feed.attach(&accountSession{})
	_, raw, _, _ := tradableFundsFixture()
	little.PutUint64(raw[4:], 42)
	event := positionEvent(raw, 0, 100)
	// Additional position in the same event belongs to a different ticket.
	row := event[len(event)-positionSize:]
	copy(row, raw[4:4+positionSize])
	little.PutUint64(row, 43)
	stream.push(event[:len(event)-1])
	if rpc.revision() != 0 {
		t.Fatal("accepted truncated batch")
	}
	stream.push(event)
	read := func(v *positionView, raw []byte) []Position {
		b, err := parseExposure(raw)
		if err != nil {
			t.Fatal(err)
		}
		v.merge(&b, v.revision())
		return b.Positions
	}
	for _, v := range []*positionView{rpc, stream} {
		rows := read(v, raw)
		if len(rows) != 1 || rows[0].Ticket != 43 {
			t.Fatal(rows)
		}
	}
	read(stream, make([]byte, 8))
	// Confirmation on the account socket must not retire the RPC correction;
	// an older duplicate arriving later must not resurrect a closed ticket.
	rpc.push(positionEvent(raw, 500000, 99))
	if rows := read(rpc, raw); len(rows) != 1 || rows[0].Ticket != 43 {
		t.Fatal(rows)
	}
	if rows := read(stream, make([]byte, 8)); len(rows) != 1 || rows[0].Ticket != 43 {
		t.Fatal(rows)
	}
	rpc.detach()
	clean := feed.attach(&accountSession{})
	rpc.push(positionEvent(raw, 0, 200))
	if clean.revision() != 0 {
		t.Fatal("detached socket modified new session")
	}
}

func TestPushedOrderDealsMatchCommentAndOrder(t *testing.T) {
	c := new(Client)
	v := c.positionFeed.attach(new(accountSession))
	first, second := fillFixture(501, 0), fillFixture(502, 0)
	putSymbolText(first[256:320], "hedge-a")
	putSymbolText(second[256:320], "hedge-b")
	body := tradeFixture(0, first, first, second)
	v.push(body)
	v.push(body)
	got := c.PushedOrderDeals(123, "hedge-a")
	if len(got) != 1 || got[0].Ticket != 501 || got[0].Position != 77 {
		t.Fatal(got)
	}
	if len(c.PushedOrderDeals(321, "hedge-a")) != 0 || len(c.PushedOrderDeals(123, "")) != 0 {
		t.Fatal("unrelated deal")
	}
}

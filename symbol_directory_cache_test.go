package mt5

import (
	"bytes"
	"context"
	"crypto/aes"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestSessionSymbolDirectoryCache(t *testing.T) {
	header, book, goldDirectory, goldSpec := sdkFundsFixture()
	var reads, accounts, specs, nextPush, instrument atomic.Uint32
	var changeDuringRead, malformedReply atomic.Bool
	instrument.Store(7)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		block, _ := aes.NewCipher(handshakeKey[:])
		for {
			_, frame, err := conn.ReadMessage()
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
			case cmdAccount:
				accounts.Add(1)
				if push := nextPush.Swap(0); push != 0 {
					sendTestPush(t, conn, uint16(push), nil)
				}
				sendTestPush(t, conn, cmd, header)
			case cmdPositions:
				sendTestPush(t, conn, cmd, book)
			case cmdSymbolSpec:
				specs.Add(1)
				spec := bytes.Clone(goldSpec)
				little.PutUint32(spec[4+1412:], instrument.Load())
				sendTestPush(t, conn, cmd, spec)
			case cmdSymbolDirectory:
				reads.Add(1)
				if malformedReply.Swap(false) {
					sendTestPush(t, conn, cmd, []byte{1})
					continue
				}
				directory := bytes.Clone(goldDirectory)
				id := instrument.Load()
				little.PutUint32(directory[4+196:], id)
				if id != 7 {
					directory = append(directory, make([]byte, symbolDirectorySize)...)
					little.PutUint32(directory, 2)
					row := directory[4+symbolDirectorySize:]
					putSymbolText(row, "NEW#")
					little.PutUint32(row[196:], 25)
				}
				if changeDuringRead.Swap(false) {
					instrument.Store(id + 1)
					sendTestPush(t, conn, cmdSymbolUpdate, nil)
				}
				sendTestPush(t, conn, cmd, directory)
			default:
				t.Errorf("unexpected command %d", cmd)
				return
			}
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	client := &Client{}
	defer client.workers.Wait()
	openSession := func() *accountSession {
		t.Helper()
		conn, _, err := websocket.DefaultDialer.DialContext(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		session := &accountSession{conn: conn, key: handshakeKey[:]}
		if err := client.startRequests(session); err != nil {
			conn.Close()
			t.Fatal(err)
		}
		return session
	}
	wantReads := func(want uint32) {
		t.Helper()
		if got := reads.Load(); got != want {
			t.Fatalf("directory reads = %d, want %d", got, want)
		}
	}
	lookup := func(session *accountSession, symbol string, want uint32) {
		t.Helper()
		err := session.withSymbolDirectory(ctx, func(directory []byte) error {
			_, id, err := findSymbol(directory, symbol)
			if err == nil && id != want {
				t.Fatalf("%s ID = %d, want %d", symbol, id, want)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	a := openSession()
	defer a.mux.stop(ErrClosed)
	for range 2 {
		funds, err := a.loadLiveFunds(ctx, func() {})
		if err != nil || funds.specs["GOLD#"].ID != 7 {
			t.Fatalf("unexpected funds snapshot: %+v, %v", funds, err)
		}
	}
	if accounts.Load() != 2 || specs.Load() != 2 {
		t.Fatal("each funds refresh must still read the account and actual symbol specs")
	}
	wantReads(1)
	nextPush.Store(cmdAccountUpdate)
	if _, err := a.snapshotRequest(ctx, cmdAccount); err != nil {
		t.Fatal(err)
	}
	lookup(a, "GOLD#", 7)
	wantReads(1)

	instrument.Store(8)
	lookup(a, "NEW#", 25)
	wantReads(2)
	lookup(a, "GOLD#", 8)
	wantReads(2)
	var missing directoryLookupError
	err := a.withSymbolDirectory(ctx, func(directory []byte) error {
		_, _, err := findSymbol(directory, "UNKNOWN#")
		return err
	})
	if !errors.As(err, &missing) {
		t.Fatalf("expected missing symbol after one retry, got %v", err)
	}
	wantReads(3)

	b := openSession()
	defer b.mux.stop(ErrClosed)
	lookup(b, "GOLD#", 8)
	wantReads(4)
	instrument.Store(9)
	nextPush.Store(cmdSymbolUpdate)
	if _, err := b.snapshotRequest(ctx, cmdAccount); err != nil {
		t.Fatal(err)
	}
	lookup(a, "GOLD#", 9)
	lookup(b, "GOLD#", 9)
	wantReads(6)

	a.mux.stop(ErrClosed)
	reconnected := openSession()
	defer reconnected.mux.stop(ErrClosed)
	malformedReply.Store(true)
	if _, err := reconnected.readSymbolDirectory(ctx, nil); err == nil {
		t.Fatal("expected invalid directory payload to fail")
	}
	wantReads(7)
	changeDuringRead.Store(true)
	lookup(reconnected, "GOLD#", 10)
	wantReads(9)
	lookup(reconnected, "GOLD#", 10)
	wantReads(9)
}

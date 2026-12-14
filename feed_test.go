package mt5

import (
	"bytes"
	"context"
	"crypto/aes"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Exercise the actual quote connection including login, multi-symbol watchlist
// and mixed one-sided updates. Only the loopback fixture receives credentials.
func TestPortfolioQuoteSubscription(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	block, _ := aes.NewCipher(handshakeKey[:])
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		send := func(cmd uint16, body []byte) {
			header := make([]byte, 5)
			little.PutUint16(header[2:], cmd)
			if err := conn.WriteMessage(websocket.BinaryMessage, encodeFrame(block, append(header, body...))); err != nil {
				t.Error(err)
			}
		}
		symbols := []string{"GOLD", "OIL"}
		directory := make([]byte, 4+2*symbolDirectorySize)
		little.PutUint32(directory, 2)
		specs := make([]byte, 4+2*symbolSpecSize)
		little.PutUint32(specs, 2)
		for i, name := range symbols {
			entry := directory[4+i*symbolDirectorySize:]
			spec := specs[4+i*symbolSpecSize:]
			for j, ch := range name {
				little.PutUint16(entry[2*j:], uint16(ch))
				little.PutUint16(spec[2*j:], uint16(ch))
			}
			little.PutUint32(entry[196:], uint32(i+1))
			little.PutUint32(spec[1412:], uint32(i+1))
			little.PutUint32(spec[1392:], 2)
		}
		ids := symbolIDsPayload([]uint32{1, 2})
		for _, step := range []struct {
			cmd   uint16
			reply []byte
		}{
			{0, append(make([]byte, 66), handshakeKey[:]...)}, {28, make([]byte, 168)}, {cmdHeartbeat, nil}, {cmdSymbolDirectory, directory}, {cmdAccount, make([]byte, 816)}, {cmdSymbolSpec, specs}, {cmdSubscribe, nil},
		} {
			_, frame, err := conn.ReadMessage()
			if err != nil {
				return
			}
			msg, err := decodeFrame(block, frame)
			if err != nil || len(msg) < 4 || little.Uint16(msg[2:]) != step.cmd {
				t.Errorf("unexpected command at %d", step.cmd)
				return
			}
			if (step.cmd == cmdSubscribe || step.cmd == cmdSymbolSpec) && !bytes.Equal(msg[4:], ids) {
				t.Error("wrong symbol ids")
				return
			}
			send(step.cmd, step.reply)
		}
		tick := func(id, mask uint32, bid, ask float64) []byte {
			row := make([]byte, 50)
			little.PutUint32(row, id)
			little.PutUint32(row[4:], 123)
			little.PutUint32(row[8:], mask)
			little.PutUint64(row[12:], math.Float64bits(bid))
			little.PutUint64(row[20:], math.Float64bits(ask))
			return row
		}
		batch := append(tick(1, 1, 100, 0), tick(2, 3, 300, 305)...)
		askUpdate := tick(1, 2, 0, 110)
		little.PutUint32(askUpdate[44:], 750)
		send(cmdTick, append(batch, askUpdate...))
		<-ctx.Done()
	}))
	defer server.Close()
	var got []Quote
	var unavailable []string
	var ready bool
	err := StreamQuotes(ctx, Config{Server: "Fixture", IP: server.Listener.Addr().String(), Login: 42, Password: "fixture"}, []string{"OIL", "MISSING", "GOLD"}, func() { ready = true }, func(s string) { unavailable = append(unavailable, s) }, func(q Quote) {
		got = append(got, q)
		if len(got) == 2 {
			cancel()
		}
	})
	if !ready || !reflect.DeepEqual(unavailable, []string{"MISSING"}) || len(got) != 2 {
		t.Fatal(ready, unavailable, got, err)
	}
	if got[0].ReceivedAt.IsZero() || got[0].ReceivedAt != got[1].ReceivedAt || got[1].BidTimeMS != 123000 || got[1].PushTimeMS != 123750 || got[1].AskTimeMS != 123750 || got[1].At.UnixMilli() != 123750 {
		t.Fatal("lost frame or side timestamps", got)
	}
	if got[0].Symbol != "OIL" || got[0].Bid != 3 || got[1].Symbol != "GOLD" || got[1].Ask != 1.1 || got[1].At.Unix() != 123 {
		t.Fatal(got)
	}
}

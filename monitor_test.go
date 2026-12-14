package mt5

import (
	"bytes"
	"context"
	"crypto/aes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Drop the first connection, then stop the listener with a terminal close
// after the second session's frames have been delivered.
func reconnectOutput(t *testing.T, serve func(*websocket.Conn, bool), listen func(context.Context, sessionConnector, io.Writer, io.Writer) error) string {
	t.Helper()
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		c.SetReadDeadline(time.Now().Add(3 * time.Second))
		resumed := r.URL.Path == "/2"
		serve(c, resumed)
		if resumed {
			c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "end test"), time.Now().Add(time.Second))
		}
	}))
	defer server.Close()
	attempts := 0
	connect := func(ctx context.Context) (*accountSession, error) {
		attempts++
		if attempts > 2 {
			return nil, errors.New("unexpected extra login")
		}
		url := fmt.Sprintf("ws%s/%d", strings.TrimPrefix(server.URL, "http"), attempts)
		c, _, err := websocket.DefaultDialer.DialContext(ctx, url, nil)
		if err != nil {
			return nil, err
		}
		return &accountSession{conn: c, key: handshakeKey[:]}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	var out bytes.Buffer
	err := listen(ctx, connect, &out, io.Discard)
	var closed *websocket.CloseError
	if attempts != 2 || !errors.As(err, &closed) || closed.Code != websocket.ClosePolicyViolation {
		t.Fatalf("attempts=%d, error=%v", attempts, err)
	}
	return out.String()
}

func sendTestPush(t *testing.T, c *websocket.Conn, cmd uint16, body []byte) {
	t.Helper()
	block, _ := aes.NewCipher(handshakeKey[:])
	header := make([]byte, 5)
	little.PutUint16(header[2:], cmd)
	if err := c.WriteMessage(websocket.BinaryMessage, encodeFrame(block, append(header, body...))); err != nil {
		t.Error(err)
	}
}

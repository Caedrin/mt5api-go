package mt5

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type directoryTransport func(*http.Request) (*http.Response, error)

func (f directoryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestWebTerminalPageLogin(t *testing.T) {
	wantFingerprint, _ := hex.DecodeString("b5a9ffeaa525658bd67a5dbffea1e423")
	block, _ := aes.NewCipher(handshakeKey[:])
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/terminal" || r.URL.RawQuery != "" || r.Header.Get("Origin") != "https://"+r.Host {
			t.Error("expected a same-origin terminal connection")
			return
		}
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		for _, cmd := range []uint16{0, 28, cmdHeartbeat} {
			_, frame, err := conn.ReadMessage()
			if err != nil {
				t.Error(err)
				return
			}
			req, err := decodeFrame(block, frame)
			if err != nil || len(req) < 4 || little.Uint16(req[2:]) != cmd {
				t.Errorf("expected command %d: %v", cmd, err)
				return
			}
			switch cmd {
			case 0:
				sendTestPush(t, conn, cmd, append(make([]byte, 66), handshakeKey[:]...))
			case 28:
				body := req[4:]
				if len(body) != 912 ||
					accountText(body[4:68]) != strings.Repeat("p", 32) ||
					accountText(body[68:196]) != "123456" ||
					!bytes.Equal(body[196:212], wantFingerprint) ||
					accountText(body[212:276]) != "campaign" ||
					accountText(body[276:340]) != "source" ||
					little.Uint32(body[476:]) != 11 ||
					accountText(body[480:736]) != "ref.example" {
					t.Error("login payload differs from the browser fixture")
				}
				sendTestPush(t, conn, cmd, make([]byte, 168))
			}
		}
	}))
	defer srv.Close()
	dialer := websocket.Dialer{TLSClientConfig: srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()}
	options := WebTerminalOptions{
		URL: srv.URL + "/terminal?utm_campaign=campaign&utm_source=source", FallbackToServer: true, Referrer: "https://Ref.Example:8443/login",
		OTP: "123456", Platform: "Win32", DevicePixelRatio: "2", Language: "zh-CN", Screen: "1920x1080", StorageID: "123",
	}
	session, err := loginWithOptions(context.Background(), "fixture", "invalid preferred IP", 42, strings.Repeat("p", 33), nil, &dialer, options)
	if err != nil {
		t.Fatal(err)
	}
	session.conn.Close()
}

func TestAccessServerLogin(t *testing.T) {
	const tlsName = "example.com" // DNS SAN on the httptest certificate.
	const serverName = "Broker-Live😀"
	const account = uint64(42)
	password := strings.Repeat("p", 33)
	upgrader := websocket.Upgrader{}
	block, _ := aes.NewCipher(handshakeKey[:])
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/terminal" || r.Host != r.Context().Value(http.LocalAddrContextKey).(net.Addr).String() ||
			r.Header.Get("Origin") != "https://"+r.Host || r.TLS.ServerName != tlsName {
			t.Error("expected IP-based Host and Origin with certificate DNS name in SNI")
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, err = readReply(conn, block); err != nil {
			t.Error(err)
			return
		}
		sendTestPush(t, conn, 0, append(make([]byte, 66), handshakeKey[:]...))
		req, err := readReply(conn, block)
		if err != nil || len(req) != 916 || little.Uint16(req[2:]) != 28 {
			t.Errorf("invalid login command: %v", err)
			return
		}
		body := req[4:]
		if accountText(body[4:476]) != password || little.Uint32(body[476:480]) != 13 ||
			accountText(body[480:736]) != serverName || little.Uint64(body[736:744]) != account {
			t.Error("invalid access-server login fields")
		}
		reply := []byte{0, 0, 28, 0, 3}
		if err = conn.WriteMessage(websocket.BinaryMessage, encodeFrame(block, reply)); err != nil {
			t.Error(err)
		}
	}))
	defer srv.Close()
	dialer := websocket.Dialer{TLSClientConfig: srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()}
	address := srv.Listener.Addr().String()
	_, err := loginWithOptions(context.Background(), serverName, address, account, password, nil, &dialer, WebTerminalOptions{AccessServerTLSName: tlsName})
	if !errors.Is(err, ErrLoginRejected) || !strings.Contains(err.Error(), "返回码 3") {
		t.Fatalf("expected server rejection, got %v", err)
	}
	_, err = loginWithOptions(context.Background(), serverName, address, account, password, nil, &dialer, WebTerminalOptions{AccessServerTLSName: "wrong.invalid"})
	var hostnameError x509.HostnameError
	if !errors.As(err, &hostnameError) {
		t.Fatalf("expected certificate hostname error, got %v", err)
	}
}

// Exercise login and the subsequent account snapshot on one TLS connection.
func TestLogin(t *testing.T) {
	const account = uint64(5000000001)
	for _, tc := range []struct {
		name string
		code byte
	}{{"accepted", 0}, {"rejected-code-3", 3}, {"rejected-code-5", 5}} {
		t.Run(tc.name, func(t *testing.T) {
			upgrader := websocket.Upgrader{}
			handler := func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/terminal" || r.Header.Get("Origin") != "https://"+r.Host {
					t.Error("unexpected endpoint or origin")
					return
				}
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				conn.SetReadDeadline(time.Now().Add(3 * time.Second))
				var sessionKey [32]byte
				if _, err := rand.Read(sessionKey[:]); err != nil {
					t.Error(err)
					return
				}
				for _, cmd := range []uint16{0, 28, cmdHeartbeat, cmdAccount, cmdPositions} {
					key := handshakeKey[:]
					if cmd != 0 {
						key = sessionKey[:]
					}
					block, _ := aes.NewCipher(key)
					kind, frame, err := conn.ReadMessage()
					if err != nil || kind != websocket.BinaryMessage {
						t.Errorf("read cmd %d: %v", cmd, err)
						return
					}
					req, err := decodeFrame(block, frame)
					if err != nil || len(req) < 4 || little.Uint16(req[2:]) != cmd {
						t.Errorf("invalid command %d: %v", cmd, err)
						return
					}
					body := req[4:]
					reply := make([]byte, 5)
					little.PutUint16(reply[2:], cmd)
					if cmd == 0 {
						if !bytes.Equal(body, make([]byte, 64)) {
							t.Error("invalid initial handshake")
							return
						}
						reply = append(reply, make([]byte, 66)...)
						reply = append(reply, sessionKey[:]...)
					} else if cmd == 28 {
						if len(body) != 912 || !bytes.Equal(body[4:10], []byte{'p', 0, 'w', 0, 0, 0}) ||
							bytes.Equal(body[196:212], make([]byte, 16)) ||
							little.Uint32(body[476:]) != 0 || accountText(body[480:736]) != "" ||
							little.Uint64(body[736:]) != account {
							t.Error("invalid login fields")
							return
						}
						reply[4] = tc.code
						reply = append(reply, make([]byte, 168)...)
						little.PutUint64(reply[5+160:], 987)
					} else if cmd == cmdHeartbeat {
						if len(body) != 0 {
							t.Error("expected an empty heartbeat payload")
							return
						}
					} else if cmd == cmdAccount {
						if len(body) != 0 {
							t.Error("account request should have an empty payload")
							return
						}
						notice := []byte{0, 0, 15, 0, 0, 0, 0, 0, 0}
						if err := conn.WriteMessage(websocket.BinaryMessage, encodeFrame(block, notice)); err != nil {
							t.Error(err)
							return
						}
						record := make([]byte, 816)
						little.PutUint64(record[9:], math.Float64bits(1234.56))
						little.PutUint64(record[17:], math.Float64bits(25))
						little.PutUint32(record[89:], 2)
						little.PutUint32(record[744:], 2)
						little.PutUint64(record[760:], math.Float64bits(20))
						copy(record[25:], []byte{'U', 0, 'S', 0, 'D', 0})
						reply = append(reply, record...)
					} else {
						if len(body) != 0 {
							t.Error("positions request should have an empty payload")
							return
						}
						reply = append(reply, make([]byte, 8)...)
					}
					if err := conn.WriteMessage(websocket.BinaryMessage, encodeFrame(block, reply)); err != nil {
						t.Error(err)
						return
					}
					if cmd == 28 && tc.code != 0 {
						return
					}
				}
			}
			srv := httptest.NewTLSServer(http.HandlerFunc(handler))
			defer srv.Close()
			dialer := websocket.Dialer{TLSClientConfig: srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()}
			// The first matching access point speaks HTTPS only. The second
			// completes the MT5 handshake. A rejection must end the login.
			httpOnly := httptest.NewTLSServer(http.NotFoundHandler())
			defer httpOnly.Close()
			directory := &http.Client{Transport: directoryTransport(func(req *http.Request) (*http.Response, error) {
				if req.URL.Query().Encode() != "company=A%F0%9F%98%80" || req.URL.Host != "mt5.mtapi.io" ||
					req.Method != http.MethodGet || req.Body != nil {
					t.Error("unexpected directory query")
				}
				data := fmt.Sprintf(`[{"results":[{"name":"A😀-Other","access":["other.invalid"]},{"name":"A😀","access":[%q,%q]}]}]`,
					strings.TrimPrefix(httpOnly.URL, "https://"), strings.TrimPrefix(srv.URL, "https://"))
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(data))}, nil
			})}
			session, err := login(context.Background(), "A😀", "", account, "pw", directory, &dialer)
			if tc.code == 0 {
				if err != nil {
					t.Fatal(err)
				}
				defer session.conn.Close()
				if session.accountID != 987 {
					t.Fatalf("unexpected account ID %d", session.accountID)
				}
				body, err := session.snapshotRequest(context.Background(), cmdAccount)
				if err != nil {
					t.Fatal(err)
				}
				a, err := parseAccount(body)
				if err != nil || a.Balance != 1234.56 || a.Currency != "USD" || a.Credit != 25 || a.StopOut != 20 {
					t.Fatalf("unexpected account: %+v, %v", a, err)
				}
				body, err = session.snapshotRequest(context.Background(), cmdPositions)
				if err != nil {
					t.Fatal(err)
				}
				p, err := parseExposure(body)
				if err != nil {
					t.Fatal(err)
				}
				var out bytes.Buffer
				f, calcErr := a.calculateFunds(p, nil, nil)
				a.printFunds(&out, p, f, calcErr)
				if !strings.Contains(out.String(), "可用保证金（计算）  1259.56 USD") {
					t.Fatal(out.String())
				}
			} else if session != nil || !errors.Is(err, ErrLoginRejected) ||
				!strings.Contains(err.Error(), fmt.Sprintf("返回码 %d", tc.code)) ||
				!strings.Contains(err.Error(), fmt.Sprintf("服务器 %q，节点 %s，登录请求体 912 字节", "A😀", srv.Listener.Addr())) {
				t.Fatalf("expected login rejection, got %v", err)
			}
			if tc.code == 0 {
				for _, ip := range []string{strings.TrimPrefix(srv.URL, "https://"), strings.TrimPrefix(httpOnly.URL, "https://")} {
					reopened, err := loginWithOptions(context.Background(), "A😀", ip, account, "pw", directory, &dialer,
						WebTerminalOptions{URL: httpOnly.URL, FallbackToServer: true})
					if err != nil {
						t.Fatal(err)
					}
					if reopened.accountID != 987 {
						t.Fatal("fallback missed the correct account")
					}
					for _, command := range []uint16{cmdAccount, cmdPositions} {
						if _, err := reopened.snapshotRequest(context.Background(), command); err != nil {
							reopened.conn.Close()
							t.Fatal(err)
						}
					}
					reopened.conn.Close()
				}
			} else {
				_, err := loginWithOptions(context.Background(), "A😀", "invalid preferred IP", account, "pw", directory, &dialer,
					WebTerminalOptions{URL: srv.URL, FallbackToServer: true})
				if !errors.Is(err, ErrLoginRejected) {
					t.Fatalf("explicit rejection fell through to another node: %v", err)
				}
			}
		})
	}
}

func TestNamedTerminal(t *testing.T) {
	for server, want := range map[string]string{
		"Exness-MT5Trial17": "mt5trial17.exwebterm.com",
		"exness-mt5real2":   "mt5real2.exwebterm.com",
		"XMGlobal-MT5 2":    "mt5-2.xm-bz.com",
		"MetaQuotes-Demo":   "web.metatrader.app",
		"Other-MT5Trial17":  "",
	} {
		if got := namedTerminal(server); got != want {
			t.Errorf("%s: got %q, want %q", server, got, want)
		}
	}
}

func TestExposureWithOpenPositionsAndOrders(t *testing.T) {
	data := make([]byte, 4+344+4+356)
	little.PutUint32(data, 1)
	little.PutUint64(data[4:], 9007199254740993)
	copy(data[4+24:], []byte{'E', 0, 'U', 0, 'R', 0})
	little.PutUint32(data[4+88:], 1)
	little.PutUint64(data[4+92:], math.Float64bits(1.09123))
	little.PutUint64(data[4+124:], 1_000_000)
	little.PutUint64(data[4+132:], math.Float64bits(-12.34))
	little.PutUint64(data[4+164:], math.Float64bits(-0.52))
	little.PutUint32(data[4+344:], 1)
	p, err := parseExposure(data)
	if err != nil || len(p.Positions) != 1 || p.Orders != 1 || p.Profit != -12.34 || p.Swap != -0.52 {
		t.Fatalf("unexpected exposure: %+v, %v", p, err)
	}
	pos := p.Positions[0]
	if pos.Ticket != 9007199254740993 || pos.Lots != "0.01" || pos.Symbol != "EUR" || pos.Side != "sell" || pos.OpenPrice != 1.09123 {
		t.Fatalf("incorrect position details: %+v", pos)
	}
	var out bytes.Buffer
	a := accountInfo{Currency: "USD", Digits: 2}
	f, calcErr := a.calculateFunds(p, nil, nil)
	a.printFunds(&out, p, f, calcErr)
	if !strings.Contains(out.String(), "未计算") || strings.Contains(out.String(), "可用保证金（计算）") {
		t.Fatal("expected an explicit unavailable margin for an active book")
	}
	if _, err := parseExposure(data[:len(data)-1]); err == nil {
		t.Fatal("accepted a truncated order")
	}
}

func TestExposureWithXMZeroPadding(t *testing.T) {
	const count = 9
	for _, orders := range []uint32{0, 1} {
		orderOffset := 4 + count*positionSize
		data := make([]byte, orderOffset+4+int(orders)*orderSize+108)
		little.PutUint32(data, count)
		for i := 0; i < count; i++ {
			little.PutUint64(data[4+i*positionSize:], uint64(i+1))
		}
		little.PutUint32(data[orderOffset:], orders)
		p, err := parseExposure(data)
		if err != nil || len(p.Positions) != count || p.Positions[count-1].Ticket != count || p.Orders != orders {
			t.Fatalf("padded snapshot with %d orders: %+v, %v", orders, p, err)
		}
		data[len(data)-1] = 1
		if _, err := parseExposure(data); err == nil {
			t.Fatal("accepted unknown nonzero trailing data")
		}
	}
}

func TestDirectoryNodeUsesTerminalIdentity(t *testing.T) {
	const name = "example.com" // DNS SAN on the httptest certificate.
	upgrader := websocket.Upgrader{}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, _ := net.SplitHostPort(r.Host)
		if host != name || r.TLS.ServerName != name || r.Header.Get("Origin") != "https://"+r.Host {
			t.Error("incorrect WebTerminal Host, SNI or Origin")
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		if _, _, err := conn.ReadMessage(); err != nil {
			t.Error(err)
			return
		}
		block, _ := aes.NewCipher(handshakeKey[:])
		reply := encodeFrame(block, make([]byte, 5+98))
		little.PutUint32(reply[4:], 0) // Real41 reply header.
		if err := conn.WriteMessage(websocket.BinaryMessage, reply); err != nil {
			t.Error(err)
		}
	}))
	defer srv.Close()
	address := srv.Listener.Addr().String()
	dialer := websocket.Dialer{TLSClientConfig: srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()}
	conn, _, err := openTerminal(context.Background(), address, name, &dialer, false)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if dialer.TLSClientConfig.ServerName != "" {
		t.Fatal("fallback changed shared TLS settings")
	}
	if conn, _, err = openTerminal(context.Background(), address, "wrong.invalid", &dialer, false); err == nil {
		conn.Close()
		t.Fatal("accepted certificate for the wrong domain")
	}
}

func TestPinnedIPWithoutCertificateVerification(t *testing.T) {
	const terminal = "mt5-2.xm-bz.com"
	upgrader := websocket.Upgrader{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS.ServerName != "" || r.Host != terminal || r.Header.Get("Origin") != "https://"+terminal {
			t.Error("fixed-IP dial must omit SNI and retain WebTerminal Host and Origin")
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		if _, _, err := conn.ReadMessage(); err != nil {
			t.Error(err)
			return
		}
		block, _ := aes.NewCipher(handshakeKey[:])
		if err := conn.WriteMessage(websocket.BinaryMessage, encodeFrame(block, make([]byte, 5+98))); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()

	const ip = "192.0.2.1" // Not a SAN on the local test certificate.
	dialer := websocket.Dialer{
		TLSClientConfig: &tls.Config{ServerName: "shared.invalid"},
		NetDialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if address != ip+":443" {
				t.Fatalf("unexpected destination %s", address)
			}
			return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
		},
	}
	conn, _, err := findTerminal(context.Background(), "XMGlobal-MT5 2", ip, nil, &dialer)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if dialer.TLSClientConfig.ServerName != "shared.invalid" || dialer.TLSClientConfig.InsecureSkipVerify {
		t.Fatal("fixed-IP mode changed the shared dialer")
	}
}

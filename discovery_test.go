package mt5

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestDirectoryIPCertificate(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent) // Reaching HTTP proves TLS completed.
	}))
	defer srv.Close()
	const ip = "192.0.2.1"
	if srv.Certificate().VerifyHostname(ip) == nil {
		t.Fatal("test requires an IP not listed on the server certificate")
	}
	for _, tc := range []struct {
		name    string
		trusted bool
		expired bool
	}{
		{"trusted without matching IP", true, false},
		{"untrusted", false, false},
		{"expired", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &tls.Config{RootCAs: x509.NewCertPool()}
			if tc.trusted {
				cfg.RootCAs.AddCert(srv.Certificate())
			}
			if tc.expired {
				cfg.Time = func() time.Time { return srv.Certificate().NotAfter.Add(time.Hour) }
			}
			d := &websocket.Dialer{TLSClientConfig: cfg, NetDialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
			}}
			_, _, err := openTerminal(context.Background(), ip+":443", "", d, false)
			var status *terminalHTTPStatus
			var unknownCA x509.UnknownAuthorityError
			var invalid x509.CertificateInvalidError
			switch {
			case !tc.trusted:
				if !errors.As(err, &unknownCA) {
					t.Fatalf("expected untrusted certificate: %v", err)
				}
			case tc.expired:
				if !errors.As(err, &invalid) || invalid.Reason != x509.Expired {
					t.Fatalf("expected expired certificate: %v", err)
				}
			default:
				if !errors.As(err, &status) || status.code != http.StatusNoContent {
					t.Fatalf("expected successful TLS handshake: %v", err)
				}
			}
		})
	}
}

func TestResolveAccessIPs(t *testing.T) {
	v4 := netip.MustParseAddr("192.0.2.1")
	v6 := netip.MustParseAddr("2001:db8::1")
	dnsErr := errors.New("unknown host")
	calls := 0
	lookup := func(_ context.Context, network, host string) ([]netip.Addr, error) {
		calls++
		if network != "ip" {
			t.Fatal(network)
		}
		switch host {
		case "node.example":
			return []netip.Addr{netip.MustParseAddr("::ffff:192.0.2.1"), v6}, nil
		case "missing.example":
			return nil, dnsErr
		default:
			t.Fatalf("unexpected DNS query %s", host)
			return nil, nil
		}
	}
	hosts := []string{"192.0.2.1:443", "missing.example:443", "node.example:443", "node.example:8443", "[2001:db8::1]:443"}
	got, err := resolveAccessIPs(context.Background(), hosts, lookup)
	if calls != 2 || !errors.Is(err, dnsErr) || !slices.Equal(got, []netip.Addr{v4, v6}) {
		t.Fatalf("got IPs %v, DNS calls %d, error %v", got, calls, err)
	}
}

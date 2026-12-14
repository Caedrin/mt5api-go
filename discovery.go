package mt5

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var errNoReachableNode = errors.New("没有 TCP 可达的 MT5 节点")

const directoryURL = "https://mt5.mtapi.io/Search"

var exnessServer = regexp.MustCompile(`(?i)^Exness-(MT5(?:Trial|Real)[0-9]*)$`)

type terminalHTTPStatus struct {
	code   int
	status string
}

func (e *terminalHTTPStatus) Error() string { return e.status }

// Some brokers publish per-server DNS names while their directory lists IPs
// with certificates that are only valid for DNS. Try the named terminal first.
func namedTerminal(server string) string {
	if parts := exnessServer.FindStringSubmatch(server); parts != nil {
		return strings.ToLower(parts[1]) + ".exwebterm.com"
	}
	if strings.EqualFold(server, "XMGlobal-MT5 2") {
		return "mt5-2.xm-bz.com"
	}
	if strings.EqualFold(server, "MetaQuotes-Demo") {
		return "web.metatrader.app"
	}
	return ""
}

func directoryHosts(ctx context.Context, server string, client *http.Client) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, directoryURL+"?company="+url.QueryEscape(server), nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("目录返回 %w", &terminalHTTPStatus{resp.StatusCode, resp.Status})
	}
	var companies []struct {
		Results []struct {
			Name   string
			Access []string
		}
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&companies); err != nil {
		return nil, fmt.Errorf("读取目录响应: %w", err)
	}
	var hosts []string
	seen := make(map[string]bool)
	for _, company := range companies {
		for _, entry := range company.Results {
			if !strings.EqualFold(entry.Name, server) {
				continue
			}
			for _, raw := range entry.Access {
				host := accessHost(raw)
				if host != "" && !seen[host] {
					hosts = append(hosts, host)
					seen[host] = true
				}
			}
		}
	}
	if len(hosts) == 0 {
		return nil, fmt.Errorf("目录中没有 %q 的可用接入地址", server)
	}
	return hosts, nil
}

func resolveAccessIPs(ctx context.Context, hosts []string, lookup func(context.Context, string, string) ([]netip.Addr, error)) ([]netip.Addr, error) {
	seenHosts := make(map[string]bool)
	seenIPs := make(map[netip.Addr]bool)
	var ips []netip.Addr
	var failures []error
	for _, address := range hosts {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		if seenHosts[host] {
			continue
		}
		seenHosts[host] = true
		var resolved []netip.Addr
		if ip, err := netip.ParseAddr(host); err == nil {
			resolved = []netip.Addr{ip}
		} else {
			resolved, err = lookup(ctx, "ip", host)
			if err != nil {
				failures = append(failures, fmt.Errorf("DNS 解析 %s：%w", host, err))
				continue
			}
			if len(resolved) == 0 {
				failures = append(failures, fmt.Errorf("DNS 未返回 %s 的 IP", host))
			}
		}
		for _, ip := range resolved {
			ip = ip.Unmap()
			if !seenIPs[ip] {
				seenIPs[ip] = true
				ips = append(ips, ip)
			}
		}
	}
	return ips, errors.Join(failures...)
}

// Directory entries are host[:port], including bracketed IPv6 addresses.
func accessHost(raw string) string {
	raw = strings.TrimSpace(raw)
	if ip := net.ParseIP(raw); ip != nil {
		return net.JoinHostPort(ip.String(), "443")
	}
	u, err := url.Parse("wss://" + raw)
	if err != nil || u.Host != raw || u.Hostname() == "" || u.User != nil || strings.HasSuffix(raw, ":") {
		return ""
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		return ""
	}
	return net.JoinHostPort(strings.ToLower(u.Hostname()), port)
}

// endpoint selects a TCP route independently of the TLS/HTTP virtual host.
type endpoint struct {
	address, host string
	delay         time.Duration
}

func (e endpoint) sameRoute(other endpoint) bool {
	return e.address == other.address && e.host == other.host
}

func directAddress(raw string) (string, bool) {
	addr := accessHost(raw)
	host, _, err := net.SplitHostPort(addr)
	return addr, err == nil && net.ParseIP(host) != nil
}

func rankEndpoints(ctx context.Context, nodes []endpoint, probe func(context.Context, string) (time.Duration, error)) ([]endpoint, error) {
	results := make(chan endpoint, len(nodes))
	jobs := make(chan endpoint, len(nodes))
	for _, node := range nodes {
		jobs <- node
	}
	close(jobs)
	var wg sync.WaitGroup
	for i := 0; i < min(16, len(nodes)); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for node := range jobs {
				if ctx.Err() != nil {
					return
				}
				latency, err := probe(ctx, node.address)
				if err == nil {
					node.delay = latency
					results <- node
				}
			}
		}()
	}
	wg.Wait()
	close(results)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var ranked []endpoint
	for node := range results {
		ranked = append(ranked, node)
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].delay == ranked[j].delay {
			return ranked[i].address < ranked[j].address
		}
		return ranked[i].delay < ranked[j].delay
	})
	if len(ranked) == 0 {
		return nil, errNoReachableNode
	}
	return ranked, nil
}

func findTerminal(ctx context.Context, server, pinnedIP string, directory *http.Client, dialer *websocket.Dialer) (*websocket.Conn, []byte, error) {
	return selectTerminalWithOptions(ctx, server, pinnedIP, directory, dialer, "", "", nil, nil)
}

func selectTerminalWithOptions(ctx context.Context, server, pinnedIP string, directory *http.Client, dialer *websocket.Dialer, authority, accessName string, previous *accountSession, verify func(endpoint, *websocket.Conn, []byte, [64]byte) error) (*websocket.Conn, []byte, error) {
	var failures []error
	var excluded string
	attempt := func(node endpoint, d *websocket.Dialer, directIP bool) (*websocket.Conn, []byte, error) {
		var token [64]byte
		if previous != nil && previous.terminal.sameRoute(node) {
			token = previous.resumeToken
		}
		conn, key, nextToken, err := openTerminalWithOptions(ctx, node.address, node.host, d, directIP, authority, token)
		if err == nil && verify != nil {
			if err = verify(node, conn, key, nextToken); err != nil {
				conn.Close()
				return nil, nil, err
			}
		}
		return conn, key, err
	}
	if accessName != "" {
		address, ok := directAddress(strings.TrimSpace(pinnedIP))
		if !ok {
			return nil, nil, errors.New("AccessServerTLSName requires IP or IP:port")
		}
		access := *dialer
		access.Proxy = nil
		access.TLSClientConfig = dialer.TLSClientConfig.Clone()
		if access.TLSClientConfig == nil {
			access.TLSClientConfig = &tls.Config{}
		}
		access.TLSClientConfig.ServerName = accessName
		access.TLSClientConfig.InsecureSkipVerify = false
		access.TLSClientConfig.MinVersion = max(access.TLSClientConfig.MinVersion, tls.VersionTLS12)
		return attempt(endpoint{address: address}, &access, false)
	}
	if authority != "" {
		return attempt(endpoint{address: accessHost(authority), host: authority}, dialer, false)
	}
	named := namedTerminal(server)
	if raw := strings.TrimSpace(pinnedIP); raw != "" {
		address, ok := directAddress(raw)
		if !ok {
			return nil, nil, fmt.Errorf("固定节点必须是 IP 或 IP:端口")
		}
		pinned := *dialer
		pinned.TLSClientConfig = dialer.TLSClientConfig.Clone()
		if pinned.TLSClientConfig == nil {
			pinned.TLSClientConfig = &tls.Config{}
		}
		pinned.TLSClientConfig.InsecureSkipVerify = true // Existing fixed-IP mode permits certificates without IP SANs.
		conn, key, err := attempt(endpoint{address: address, host: named}, &pinned, true)
		if err == nil || errors.Is(err, ErrLoginRejected) {
			return conn, key, err
		}
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		failures = append(failures, fmt.Errorf("首选节点 %s: %w", address, err))
		excluded = address
		dialer = &pinned // Preserve fixed-IP TLS policy on failover.
	}
	hosts, dirErr := directoryHosts(ctx, server, directory)
	if named != "" {
		hosts = append(hosts, net.JoinHostPort(named, "443"))
	}
	if dirErr != nil {
		failures = append(failures, dirErr)
	}
	seen := map[endpoint]bool{}
	var nodes []endpoint
	for _, raw := range hosts {
		host, port, _ := net.SplitHostPort(raw)
		ips, err := resolveAccessIPs(ctx, []string{raw}, net.DefaultResolver.LookupNetIP)
		if err != nil {
			failures = append(failures, err)
		}
		authority := named
		if authority == "" && net.ParseIP(host) == nil {
			authority = host
		}
		for _, ip := range ips {
			n := endpoint{address: net.JoinHostPort(ip.String(), port), host: authority}
			if n.address != excluded && !seen[n] {
				seen[n] = true
				nodes = append(nodes, n)
			}
		}
	}
	ranked, err := rankEndpoints(ctx, nodes, func(ctx context.Context, address string) (time.Duration, error) {
		dial := net.Dialer{Timeout: 2 * time.Second}
		start := time.Now()
		c, err := dial.DialContext(ctx, "tcp", address)
		delay := time.Since(start)
		if c != nil {
			c.Close()
		}
		return delay, err
	})
	if err != nil && len(nodes) > 0 {
		failures = append(failures, err)
	}
	for _, node := range ranked {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		conn, key, err := attempt(node, dialer, false)
		if err == nil || errors.Is(err, ErrLoginRejected) {
			return conn, key, err
		}
		failures = append(failures, fmt.Errorf("%s: %w", node.address, err))
	}
	return nil, nil, fmt.Errorf("找不到 %q 可用的 WebSocket 终端: %w", server, errors.Join(failures...))
}

// An IP from the directory supplies a route, but may have no corresponding IP
// SAN. Validate the server certificate chain without binding it to that route.
func verifyDirectoryIP(cfg *tls.Config) {
	checkPeer, checkConnection := cfg.VerifyPeerCertificate, cfg.VerifyConnection
	cfg.InsecureSkipVerify = true // VerifyConnection performs the chain check below.
	cfg.VerifyPeerCertificate = nil
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 {
			return errors.New("MT5 节点未提供 TLS 证书")
		}
		opts := x509.VerifyOptions{Roots: cfg.RootCAs, Intermediates: x509.NewCertPool()}
		if cfg.Time != nil {
			opts.CurrentTime = cfg.Time()
		}
		for _, cert := range state.PeerCertificates[1:] {
			opts.Intermediates.AddCert(cert)
		}
		chains, err := state.PeerCertificates[0].Verify(opts)
		if err != nil {
			return err
		}
		if checkPeer != nil && !state.DidResume {
			raw := make([][]byte, len(state.PeerCertificates))
			for i, cert := range state.PeerCertificates {
				raw[i] = cert.Raw
			}
			if err := checkPeer(raw, chains); err != nil {
				return err
			}
		}
		if checkConnection != nil {
			state.VerifiedChains = chains
			return checkConnection(state)
		}
		return nil
	}
}

func openTerminal(ctx context.Context, address, terminalName string, dialer *websocket.Dialer, directIP bool) (*websocket.Conn, []byte, error) {
	conn, key, _, err := openTerminalWithOptions(ctx, address, terminalName, dialer, directIP, "", [64]byte{})
	return conn, key, err
}

func openTerminalWithOptions(ctx context.Context, address, terminalName string, dialer *websocket.Dialer, directIP bool, pageAuthority string, token [64]byte) (*websocket.Conn, []byte, [64]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	attempt := *dialer
	cfg := dialer.TLSClientConfig.Clone()
	if cfg == nil {
		cfg = &tls.Config{}
	}
	attempt.TLSClientConfig = cfg
	if directIP {
		// Let the IP in the dial URL determine TLS identity. TLS omits SNI for IPs.
		cfg.ServerName = ""
	}
	authority := address
	dialAuthority := address
	if pageAuthority != "" {
		authority, dialAuthority = pageAuthority, pageAuthority
		cfg.ServerName = (&url.URL{Host: authority}).Hostname()
		cfg.InsecureSkipVerify = false
	} else if terminalName != "" {
		// Preserve the WebTerminal HTTP virtual host for both routing modes.
		_, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, nil, [64]byte{}, err
		}
		authority = terminalName
		if port != "443" {
			authority = net.JoinHostPort(terminalName, port)
		}
		if !directIP {
			cfg.ServerName = terminalName
		}
	} else if _, isIP := directAddress(address); isIP && cfg.ServerName == "" && !cfg.InsecureSkipVerify {
		verifyDirectoryIP(cfg)
	}
	headers := http.Header{"Host": {authority}, "Origin": {"https://" + authority}}
	conn, resp, err := attempt.DialContext(ctx, "wss://"+dialAuthority+"/terminal", headers)
	if err != nil {
		if resp != nil {
			resp.Body.Close()
			return nil, nil, [64]byte{}, fmt.Errorf("WebSocket 升级 (%s): HTTP %w: %w", authority, &terminalHTTPStatus{resp.StatusCode, resp.Status}, err)
		}
		return nil, nil, [64]byte{}, fmt.Errorf("TLS / WebSocket 连接 (%s): %w", authority, err)
	}
	conn.SetReadLimit(1 << 20)
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	deadline, _ := ctx.Deadline()
	if err = setDeadlines(conn, deadline); err == nil {
		var auth []byte
		auth, err = exchange(conn, handshakeKey[:], 0, token[:])
		if err == nil && (len(auth) == 82 || len(auth) == 90 || len(auth) == 98) {
			return conn, auth[66:], [64]byte(auth[2:66]), nil
		}
		if err == nil {
			err = errors.New("握手响应缺少会话密钥")
		}
	}
	conn.Close()
	return nil, nil, [64]byte{}, fmt.Errorf("MT5 会话握手 (%s): %w", authority, err)
}

func setDeadlines(conn *websocket.Conn, deadline time.Time) error {
	if err := conn.SetReadDeadline(deadline); err != nil {
		return err
	}
	return conn.SetWriteDeadline(deadline)
}

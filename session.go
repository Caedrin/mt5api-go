package mt5

import (
	"context"
	"crypto/aes"
	"crypto/rand"
	"crypto/sha1"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type accountSession struct {
	// During a funds refresh, preserve pushes interleaved with snapshot replies.
	mux           *requestMux
	positionView  *positionView
	directory     symbolDirectoryCache
	onPush        func(uint16, []byte) error
	conn          *websocket.Conn
	key           []byte
	accountID     uint64
	endpoint      string
	terminal      endpoint
	resumeToken   [64]byte
	savedPassword [160]byte
}

// WebTerminalOptions describes the page context used by WebTerminal login.
type WebTerminalOptions struct {
	// URL is the HTTPS page URL. When set, the SDK connects to that origin.
	URL string
	// AccessServerTLSName selects direct access-server login at Config.IP and
	// verifies the TLS certificate for this name. It cannot be combined with URL.
	AccessServerTLSName string
	// FallbackToServer tries the preferred IP and server discovery after a
	// WebTerminal connection failure. An explicit login rejection is final.
	FallbackToServer bool
	// Referrer is the URL of the page that opened WebTerminal.
	Referrer string
	// OTP is the one-time code entered on the login form.
	OTP string
	// These values feed the same fingerprint as the browser. Screen is
	// "longer x shorter" without spaces, or empty when no screen is available.
	Platform, DevicePixelRatio, Language, Screen, StorageID string
}

type loginMetadata struct {
	otp, referrerHost, utmCampaign, utmSource string
	fingerprint                               [16]byte
}

var defaultStorageID = sync.OnceValues(func() (string, error) {
	var seed [8]byte
	if _, err := rand.Read(seed[:]); err != nil {
		return "", err
	}
	return strconv.FormatUint(little.Uint64(seed[:])%1000001, 10), nil
})

func terminalLoginOptions(options WebTerminalOptions) (loginMetadata, string, error) {
	meta := loginMetadata{otp: options.OTP}
	storageID := options.StorageID
	if storageID == "" {
		var err error
		storageID, err = defaultStorageID()
		if err != nil {
			return meta, "", err
		}
	}
	input := strings.Join([]string{options.Platform, options.DevicePixelRatio, options.Language, options.Screen, storageID}, ";")
	digest := sha1.Sum([]byte(input))
	copy(meta.fingerprint[:], digest[:16])
	if options.Referrer != "" {
		referrer, err := url.Parse(options.Referrer)
		if err != nil || referrer.Hostname() == "" {
			return meta, "", errors.New("WebTerminal Referrer must be an absolute URL")
		}
		meta.referrerHost = strings.ToLower(referrer.Hostname())
		if strings.Contains(meta.referrerHost, ":") {
			meta.referrerHost = "[" + meta.referrerHost + "]"
		}
	}
	if options.URL == "" {
		return meta, "", nil
	}
	page, err := url.Parse(options.URL)
	if err != nil || page.Scheme != "https" || page.Hostname() == "" || page.User != nil || accessHost(page.Host) == "" {
		return meta, "", errors.New("WebTerminal URL must be an HTTPS page URL")
	}
	meta.utmCampaign, meta.utmSource = page.Query().Get("utm_campaign"), page.Query().Get("utm_source")
	return meta, strings.TrimSuffix(strings.ToLower(page.Host), ":443"), nil
}

type previousSessionKey struct{}

func login(ctx context.Context, server, pinnedIP string, account uint64, password string, directory *http.Client, dialer *websocket.Dialer) (*accountSession, error) {
	return loginWithOptions(ctx, server, pinnedIP, account, password, directory, dialer, WebTerminalOptions{})
}

func loginWithOptions(ctx context.Context, server, pinnedIP string, account uint64, password string, directory *http.Client, dialer *websocket.Dialer, options WebTerminalOptions) (*accountSession, error) {
	accessName := strings.TrimSpace(options.AccessServerTLSName)
	if accessName != "" && options.URL != "" {
		return nil, errors.New("AccessServerTLSName cannot be combined with WebTerminal URL")
	}
	if options.URL != "" && options.FallbackToServer {
		direct := options
		direct.FallbackToServer = false
		attemptTimeout := 5 * time.Second
		if deadline, ok := ctx.Deadline(); ok {
			attemptTimeout = min(attemptTimeout, time.Until(deadline)/2)
		}
		directCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		session, directErr := loginWithOptions(directCtx, server, "", account, password, directory, dialer, direct)
		cancel()
		if directErr == nil || errors.Is(directErr, ErrLoginRejected) || ctx.Err() != nil {
			return session, directErr
		}
		if strings.TrimSpace(server) == "" {
			return nil, directErr
		}
		options.URL, options.Referrer, options.OTP = "", "", ""
		options.FallbackToServer = false
		session, fallbackErr := loginWithOptions(ctx, server, pinnedIP, account, password, directory, dialer, options)
		if fallbackErr != nil {
			return nil, errors.Join(fmt.Errorf("首选 WebTerminal: %w", directErr), fallbackErr)
		}
		return session, nil
	}
	server = strings.TrimSpace(server)
	if (server == "" && options.URL == "") || account == 0 || password == "" {
		return nil, errors.New("需要 Server、Login 和 Password")
	}
	var payload []byte
	var authority string
	if accessName != "" {
		payload = accessServerLoginPayload(account, password, server)
	} else {
		meta, pageAuthority, err := terminalLoginOptions(options)
		if err != nil {
			return nil, err
		}
		authority = pageAuthority
		payload, err = loginPayload(account, password, meta, 0)
		if err != nil {
			return nil, err
		}
	}
	previous, _ := ctx.Value(previousSessionKey{}).(*accountSession)
	if accessName != "" {
		previous = nil // Access servers use a fresh login request on reconnect.
	}
	var session *accountSession
	_, _, err := selectTerminalWithOptions(ctx, server, pinnedIP, directory, dialer, authority, accessName, previous, func(node endpoint, conn *websocket.Conn, key []byte, token [64]byte) error {
		stop := context.AfterFunc(ctx, func() { conn.Close() })
		defer stop()
		var loginBody []byte
		if previous != nil && previous.terminal.sameRoute(node) {
			loginBody = append([]byte(nil), payload...)
			little.PutUint64(loginBody[904:], previous.accountID)
			clear(loginBody[68:196])
			if previous.savedPassword != ([160]byte{}) {
				clear(loginBody[4:68])
				copy(loginBody[744:904], previous.savedPassword[:])
			}
		} else {
			loginBody = payload
		}
		id, savedPassword, err := authenticate(ctx, conn, key, loginBody)
		if err != nil {
			return fmt.Errorf("服务器 %q，节点 %s，登录请求体 %d 字节: %w", server, node.address, len(payload), err)
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return err
		}
		if err := writeCommand(conn, block, cmdHeartbeat, nil); err != nil {
			return fmt.Errorf("发送登录心跳: %w", err)
		}
		session = &accountSession{conn: conn, key: key, accountID: id, endpoint: node.address, terminal: node, resumeToken: token, savedPassword: savedPassword}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return session, nil
}

func authenticate(ctx context.Context, conn *websocket.Conn, key, payload []byte) (uint64, [160]byte, error) {
	loginCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	deadline, _ := loginCtx.Deadline()
	if err := setDeadlines(conn, deadline); err != nil {
		return 0, [160]byte{}, err
	}
	reply, err := exchange(conn, key, 28, payload)
	if err != nil {
		return 0, [160]byte{}, fmt.Errorf("账号登录失败: %w", err)
	}
	if len(reply) < 168 {
		return 0, [160]byte{}, errors.New("登录响应缺少账户标识")
	}
	return little.Uint64(reply[160:168]), [160]byte(reply[:160]), nil
}

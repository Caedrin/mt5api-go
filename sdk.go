// Package mt5 provides an account-scoped MT5 WebTerminal trading client.
// The host application supplies broker-adjusted quotes via UpdateQuote.
package mt5

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

var ErrLoginRejected = errors.New("MT5 login rejected")
var ErrClosed = errors.New("MT5 client closed")

// Deprecated: Order submission no longer requires an external quote.
var ErrNoQuote = errors.New("no fresh external quote")

var ErrOrderUnknown = errors.New("order outcome unknown")

type Config struct {
	Server      string // Broker server name, required for node discovery.
	IP          string // Preferred IP[:port]; directory discovery on connection failure.
	Login       uint64
	Password    string
	MaxQuoteAge time.Duration // Default 5 seconds.
	WebTerminal WebTerminalOptions
	// BrokerWallTimeQuotes converts StreamQuotes timestamps using the MT5 account server offset.
	BrokerWallTimeQuotes bool
	// OnOrderRequest observes the final parameters immediately before a trade frame write.
	// It runs synchronously on the writer and must return promptly without calling the client.
	OnOrderRequest func(OrderRequestTrace)
}

type Client struct {
	connect          sessionConnector
	identity         string
	loginID          uint64
	ctx              context.Context
	cancel           context.CancelFunc
	workers          sync.WaitGroup
	gate             chan struct{}         // Serializes connection setup and shutdown only.
	brokerOffset     atomic.Pointer[int64] // Latest validated account header, retained during book refresh.
	rpc              atomic.Pointer[accountSession]
	positionFeed     positionFeed
	directoryChanges atomic.Uint64
	onOrderRequest   func(OrderRequestTrace)
	closeOnce        sync.Once

	mu               sync.Mutex
	valuationMu      sync.Mutex // Serializes valuation without blocking quote access.
	valuationPending bool
	quoteEpoch       uint64 // Changes when cached quotes are cleared or expire.
	book             *liveFunds
	maxAge           time.Duration
	quotes           map[string]Quote
	specs            map[string]SymbolInfo
	specGeneration   uint64
	brokerSnapshotAt time.Time
	snapshot         AccountSnapshot
	watchers         map[chan AccountSnapshot]struct{}
}

func Connect(ctx context.Context, cfg Config) (*Client, error) {
	cfg.Server = strings.TrimSpace(cfg.Server)
	cfg.IP = strings.TrimSpace(cfg.IP)
	if _, ok := directAddress(cfg.Server); ok && cfg.WebTerminal.URL == "" {
		return nil, errors.New("Server must be the MT5 server name; place the preferred address in IP")
	}
	if cfg.MaxQuoteAge < 0 {
		return nil, errors.New("MaxQuoteAge must be positive")
	}
	if cfg.MaxQuoteAge == 0 {
		cfg.MaxQuoteAge = 5 * time.Second
	}
	connect := func(ctx context.Context) (*accountSession, error) {
		return loginWithOptions(ctx, cfg.Server, cfg.IP, cfg.Login, cfg.Password, http.DefaultClient, websocket.DefaultDialer, cfg.WebTerminal)
	}
	return connectClient(ctx, connect, cfg)
}

func connectClient(ctx context.Context, connect sessionConnector, cfg Config) (*Client, error) {
	rpc, err := connect(ctx)
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(context.Background())
	c := &Client{connect: connect, identity: cfg.Server, loginID: cfg.Login, ctx: life, cancel: cancel, gate: make(chan struct{}, 1), maxAge: cfg.MaxQuoteAge, quotes: map[string]Quote{}, specs: map[string]SymbolInfo{}, watchers: map[chan AccountSnapshot]struct{}{}, onOrderRequest: cfg.OnOrderRequest}
	ready := make(chan error, 1)
	var once sync.Once
	notify := func(err error) { once.Do(func() { ready <- err }) }
	if err := c.startRequests(rpc); err != nil {
		rpc.conn.Close()
		cancel()
		return nil, err
	}
	c.workers.Add(3)
	c.rpc.Store(rpc)
	go func() {
		defer c.workers.Done()
		err := monitorStream(life, connect, io.Discard, "account", func(s *accountSession) error {
			err := c.listenAccount(s, func() { notify(nil) })
			c.invalidateAccount(err)
			return err
		})
		c.invalidateAccount(err)
		notify(err)
	}()
	go c.maintain()
	go c.monitorQuoteAge()
	select {
	case <-ctx.Done():
		c.Close()
		return nil, ctx.Err()
	case err := <-ready:
		if err != nil {
			c.Close()
			return nil, err
		}
		return c, nil
	}
}

// Close cancels subscriptions and waits for in-flight request I/O to stop.
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.cancel()
		c.gate <- struct{}{}
		if s := c.rpc.Load(); s != nil && !s.mux.closed() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, _ = s.mux.query(ctx, cmdLogout, nil)
			cancel()
			s.mux.stop(ErrClosed)
		}
		<-c.gate
		c.workers.Wait()
	})
	return nil
}

func (c *Client) startRequests(s *accountSession) error {
	mux, err := newRequestMux(s)
	if err != nil {
		return err
	}
	s.mux = mux
	s.directory.sharedChanges = &c.directoryChanges
	mux.onOrderRequest = c.onOrderRequest
	view := c.positionFeed.attach(s)
	mux.onPush = func(cmd uint16, body []byte) {
		switch cmd {
		case cmdTradePush:
			view.push(body)
		case cmdSymbolUpdate, cmdMarginSpreads:
			s.invalidateSymbolDirectory()
			c.invalidateSpecs()
		case cmdAccountUpdate:
			c.invalidateSpecs()
		}
	}
	c.workers.Add(1)
	go func() { defer c.workers.Done(); defer view.detach(); mux.read() }()
	return nil
}

// TradingEndpoint returns the authenticated trading node's host:port, or an
// empty string while disconnected. Reading it never dials or refreshes MT5.
func (c *Client) TradingEndpoint() string {
	s := c.rpc.Load()
	if s == nil || c.ctx.Err() != nil || s.mux.closed() {
		return ""
	}
	return s.endpoint
}

func (c *Client) maintain() {
	defer c.workers.Done()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	delay := time.Second
	var retryAt time.Time
	for c.ctx.Err() == nil {
		s := c.rpc.Load()
		if s != nil && !s.mux.closed() {
			select {
			case <-c.ctx.Done():
				return
			case <-s.mux.done:
			case <-ticker.C:
				s.mux.heartbeat(c.ctx)
				if !s.mux.closed() {
					delay, retryAt = time.Second, time.Time{}
				}
			}
			continue
		}
		if remaining := time.Until(retryAt); remaining > 0 {
			timer := time.NewTimer(remaining)
			select {
			case <-c.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
		_ = c.withSession(ctx, func(context.Context, *accountSession) error { return nil })
		cancel()
		retryAt = time.Now().Add(delay)
		delay = min(2*delay, 30*time.Second)
	}
}

func (c *Client) monitorQuoteAge() {
	defer c.workers.Done()
	ticker := time.NewTicker(min(c.maxAge, time.Second))
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			c.expireQuotes(time.Now())
		}
	}
}

func (c *Client) withSession(ctx context.Context, run func(context.Context, *accountSession) error) error {
	return c.useSession(ctx, true, run)
}

func (c *Client) useSession(ctx context.Context, reconnect bool, run func(context.Context, *accountSession) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()
	select {
	case c.gate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	if c.ctx.Err() != nil {
		<-c.gate
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		<-c.gate
		return err
	}
	s := c.rpc.Load()
	if s == nil || s.mux.closed() {
		if !reconnect {
			<-c.gate
			return ErrClosed
		}
		c.invalidateSpecs()
		var err error
		s, err = c.connect(context.WithValue(ctx, previousSessionKey{}, s))
		if err == nil {
			err = c.startRequests(s)
			if err != nil {
				s.conn.Close()
			}
		}
		if err != nil {
			<-c.gate
			return err
		}
		c.rpc.Store(s)
	}
	c.workers.Add(1)
	<-c.gate
	defer c.workers.Done()
	return run(ctx, s)
}

func (c *Client) symbol(ctx context.Context, s *accountSession, name string, refresh bool) (SymbolInfo, error) {
	c.mu.Lock()
	cached, ok := c.specs[name]
	generation := c.specGeneration
	c.mu.Unlock()
	if ok && !refresh {
		return cached, nil
	}
	spec, err := s.symbolInfo(ctx, name)
	if err == nil {
		c.mu.Lock()
		if generation == c.specGeneration && c.rpc.Load() == s && !s.mux.closed() {
			c.specs[name] = spec
		}
		c.mu.Unlock()
	}
	return spec, err
}

// Symbols lists the broker's symbol names in directory order, including suffixes.
func (c *Client) Symbols(ctx context.Context) ([]string, error) {
	var names []string
	err := c.withSession(ctx, func(ctx context.Context, s *accountSession) error {
		directory, err := s.readSymbolDirectory(ctx, nil)
		if err != nil {
			return err
		}
		body := directory.body
		count, err := symbolDirectoryCount(body)
		if err != nil {
			return err
		}
		names = make([]string, count)
		for i := range names {
			off := 4 + i*symbolDirectorySize
			names[i] = accountText(body[off : off+64])
		}
		return nil
	})
	return names, err
}

// CachedSymbol returns the current session's preloaded contract rules without I/O.
func (c *Client) CachedSymbol(name string) (SymbolInfo, bool) {
	session := c.rpc.Load()
	if session == nil || session.mux.closed() {
		return SymbolInfo{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	info, ok := c.specs[name]
	info.MarketFillPolicies = append([]string(nil), info.MarketFillPolicies...)
	info.SwapRates = append([]float64(nil), info.SwapRates...)
	return info, ok
}

func (c *Client) Symbol(ctx context.Context, name string) (info SymbolInfo, err error) {
	return c.readSymbol(ctx, name, false)
}

// RefreshSymbol rereads the broker's current symbol and account group rules.
func (c *Client) RefreshSymbol(ctx context.Context, name string) (SymbolInfo, error) {
	return c.readSymbol(ctx, name, true)
}

func (c *Client) readSymbol(ctx context.Context, name string, refresh bool) (info SymbolInfo, err error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return info, errors.New("empty symbol")
	}
	err = c.withSession(ctx, func(ctx context.Context, s *accountSession) error {
		var err error
		info, err = c.symbol(ctx, s, name, refresh)
		info.MarketFillPolicies = append([]string(nil), info.MarketFillPolicies...)
		info.SwapRates = append([]float64(nil), info.SwapRates...)
		return err
	})
	return
}

type MarketOrderRequest struct {
	Symbol, Side, Lots, ClientOrderID string
	// Deprecated: Market orders always skip external quote lookup.
	AllowMissingQuote bool
}
type CloseRequest struct {
	ClientOrderID string
	PositionID    uint64
	Lots          string
	// RequestPrice is the caller-supplied price. Nil or zero sends an unpriced market close.
	RequestPrice *float64
	// Deprecated: Market closes always skip external quote lookup.
	AllowMissingQuote bool
} // Empty Lots closes the entire position.

func (c *Client) PlaceMarketOrder(ctx context.Context, r MarketOrderRequest) (report OrderReport, err error) {
	started := time.Now()
	units, err := lotUnits(r.Lots)
	if err != nil || units == 0 || r.Symbol == "" || (r.Side != "buy" && r.Side != "sell") {
		return report, errors.New("invalid symbol, side or lot size")
	}
	id, err := orderIDForRequest(r.ClientOrderID)
	if err != nil {
		return report, err
	}
	err = c.withSession(ctx, func(ctx context.Context, s *accountSession) error {
		spec, err := c.symbol(ctx, s, r.Symbol, false)
		if err != nil {
			return err
		}
		order, err := prepareMarketOrder(spec, r.Side, units)
		if err != nil {
			return err
		}
		order.ClientOrderID = id
		report, err = c.submit(ctx, s, order, started)
		return err
	})
	return
}

// SubmitHedge sends the offsetting leg for a confirmed external fill using the
// symbol rules checked before the first leg. A nonzero ticket targets that
// position; side is the execution side. Sends with a zero request price without
// dialing, querying the broker, or looking up a quote first.
func (c *Client) SubmitHedge(ctx context.Context, spec SymbolInfo, side, lots string, ticket uint64) (report OrderReport, err error) {
	return c.SubmitHedgeWithID(ctx, spec, side, lots, ticket, "")
}

// SubmitHedgeWithID uses the supplied broker comment for crash reconciliation.
// An empty ID keeps the normal randomly generated identifier.
func (c *Client) SubmitHedgeWithID(ctx context.Context, spec SymbolInfo, side, lots string, ticket uint64, clientID string) (OrderReport, error) {
	return c.submitHedge(ctx, spec, side, lots, ticket, clientID, 0)
}

// SubmitHedgeWithPrice closes the specified position at market using a
// caller-supplied request price. Side is the execution side. The method uses
// the existing trading connection and skips quote and position lookup.
func (c *Client) SubmitHedgeWithPrice(ctx context.Context, spec SymbolInfo, side, lots string, ticket uint64, clientID string, price float64) (OrderReport, error) {
	if ticket == 0 {
		return OrderReport{}, errors.New("position ID must be positive")
	}
	price, err := normalizeClosePrice(price)
	if err != nil {
		return OrderReport{}, err
	}
	return c.submitHedge(ctx, spec, side, lots, ticket, clientID, price)
}

func (c *Client) submitHedge(ctx context.Context, spec SymbolInfo, side, lots string, ticket uint64, clientID string, price float64) (report OrderReport, err error) {
	started := time.Now()
	if session := c.rpc.Load(); session == nil || session.mux.closed() {
		return report, ErrClosed
	}
	units, err := lotUnits(lots)
	if err != nil {
		return report, err
	}
	order, err := buildMarketOrder(spec, side, units, ticket)
	if err != nil {
		return report, err
	}
	order.ClientOrderID, err = orderIDForRequest(clientID)
	if err != nil {
		return report, err
	}
	order.requestPrice = price
	err = c.useSession(ctx, false, func(ctx context.Context, s *accountSession) error {
		report, err = c.submit(ctx, s, order, started)
		return err
	})
	return report, err
}

func (c *Client) ClosePosition(ctx context.Context, r CloseRequest) (report OrderReport, err error) {
	started := time.Now()
	if r.PositionID == 0 {
		return report, errors.New("position ID must be positive")
	}
	var price float64
	if r.RequestPrice != nil {
		price, err = normalizeClosePrice(*r.RequestPrice)
		if err != nil {
			return report, err
		}
	}
	var units uint64
	if r.Lots != "" {
		units, err = lotUnits(r.Lots)
		if err != nil || units == 0 {
			return report, errors.New("invalid closing lots")
		}
	}
	id, err := orderIDForRequest(r.ClientOrderID)
	if err != nil {
		return report, err
	}
	err = c.withSession(ctx, func(ctx context.Context, s *accountSession) error {
		p, err := s.openPosition(ctx, r.PositionID)
		if err != nil {
			return err
		}
		spec, err := c.symbol(ctx, s, p.Symbol, false)
		if err != nil {
			return err
		}
		order, err := prepareClose(spec, p, units)
		if err != nil {
			return err
		}
		order.ClientOrderID = id
		order.requestPrice = price
		report, err = c.submit(ctx, s, order, started)
		return err
	})
	return
}

func (c *Client) submit(ctx context.Context, s *accountSession, order marketOrder, started time.Time) (OrderReport, error) {
	preflightMS := milliseconds(time.Since(started))
	var offset *int64
	report, err := s.mux.trade(ctx, order, func(*marketOrder) error {
		offset = c.brokerOffset.Load()
		return nil
	})
	if report.WireTiming != nil {
		report.WireTiming.PreflightMS = preflightMS
	}
	report.BrokerOffsetSeconds = offset
	if report.Status == "unknown" {
		return report, fmt.Errorf("%w (request %d, client order %q): %w", ErrOrderUnknown, report.RequestID, report.ClientOrderID, errors.Join(errors.New("verify account history before resubmission"), err))
	}
	return report, err
}

// Positions reads current positions from MT5, including after a partial close.
func (c *Client) Positions(ctx context.Context) (positions []Position, err error) {
	err = c.withSession(ctx, func(ctx context.Context, s *accountSession) error {
		book, err := s.positions(ctx)
		positions = book.Positions
		return err
	})
	return
}

// OrderHistory uses inclusive broker-calendar dates (YYYY-MM-DD); empty bounds are open.
func (c *Client) OrderHistory(ctx context.Context, ticket uint64, from, to string) (result OrderHistory, err error) {
	if ticket == 0 {
		return result, errors.New("order ticket must be positive")
	}
	return c.orderHistory(ctx, ticket, "", from, to)
}

// OrderHistoryByClientOrderID matches an exact broker comment on this account.
// Found=false means no matching history is visible in the requested period.
func (c *Client) OrderHistoryByClientOrderID(ctx context.Context, id, from, to string) (OrderHistory, error) {
	if err := validateClientOrderID(id); err != nil {
		return OrderHistory{}, err
	}
	return c.orderHistory(ctx, 0, id, from, to)
}

func (c *Client) orderHistory(ctx context.Context, ticket uint64, id, from, to string) (result OrderHistory, err error) {
	period, err := historyRange(from, to)
	if err != nil {
		return result, err
	}
	err = c.withSession(ctx, func(ctx context.Context, s *accountSession) error {
		body, err := s.request(ctx, cmdHistory, period)
		if err != nil {
			return err
		}
		result, err = parseOrderHistory(body, ticket, id)
		result.From, result.To = from, to
		return err
	})
	return
}

// WatchDeals blocks until cancellation or failure. Use a separate goroutine.
// stateDir should be a persistent container volume. Checkpoint after callback success.
func (c *Client) WatchDeals(ctx context.Context, stateDir string, handle func(Deal) error) error {
	if handle == nil {
		return errors.New("missing deal handler")
	}
	if c.ctx.Err() != nil {
		return ErrClosed
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()
	path, err := dealStatePath(stateDir, c.identity, c.loginID)
	if err != nil {
		return err
	}
	state, err := openDealState(path, func(d Deal) error {
		if err := handle(d); err != nil {
			return fmt.Errorf("%w: %w", errStreamOutput, err)
		}
		return nil
	}, time.Now())
	if err != nil {
		return err
	}
	defer state.db.Close()
	return monitorStream(ctx, c.connect, io.Discard, "deals", func(s *accountSession) error { return s.streamDeals(ctx, state) })
}

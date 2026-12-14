package mt5

import (
	"context"

	"errors"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"
)

// Quote is a complete top-of-book update for the account's exact broker symbol.
// At is the source time. Bid and Ask already include the account spread.
type Quote struct {
	Symbol         string
	Bid, Ask, Last float64
	At             time.Time
	// StreamQuotes captures one local receive time per WebSocket frame, before decoding.
	ReceivedAt           time.Time
	PushTimeMS           int64 // raw timestamp of the emitted MT5 row
	BidTimeMS, AskTimeMS int64 // original broker clock for each side
}

func (q Quote) fresh(now time.Time, maxAge time.Duration) bool {
	return !q.At.IsZero() && !q.At.After(now.Add(2*time.Second)) && now.Sub(q.At) <= maxAge
}

type AccountSnapshot struct {
	AccountInfo
	Login                          uint64
	Synced                         bool // A complete broker snapshot has been received on the current account session.
	Refreshing                     bool // A broker push triggered a refresh; funds still describe the preceding snapshot.
	Positions                      []Position
	StopOutEstimates               map[string]StopOutEstimate
	PendingOrders                  uint32
	Equity, Margin, FreeMargin     float64
	MarginLevel                    *float64
	RequiredSymbols, MissingQuotes []string
	SnapshotAt                     time.Time // Time of the last broker refresh, independent of quote arrivals.
	Error                          string    // Account stream or unsupported valuation error.
}

func (s AccountSnapshot) clone() AccountSnapshot {
	s.Positions = slices.Clone(s.Positions)
	s.StopOutEstimates = maps.Clone(s.StopOutEstimates)
	s.RequiredSymbols = slices.Clone(s.RequiredSymbols)
	s.MissingQuotes = slices.Clone(s.MissingQuotes)
	if s.MarginLevel != nil {
		level := *s.MarginLevel
		s.MarginLevel = &level
	}
	return s
}

func (c *Client) Account() AccountSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.snapshot.clone()
}

// WatchAccount delivers the current snapshot and coalesces subsequent updates.
// The stream closes when ctx is canceled or the client closes.
func (c *Client) WatchAccount(ctx context.Context) <-chan AccountSnapshot {
	ch := make(chan AccountSnapshot, 1)
	c.mu.Lock()
	if c.ctx.Err() != nil || ctx.Err() != nil {
		close(ch)
		c.mu.Unlock()
		return ch
	}
	c.watchers[ch] = struct{}{}
	ch <- c.snapshot.clone()
	c.mu.Unlock()
	go func() {
		select {
		case <-ctx.Done():
		case <-c.ctx.Done():
		}
		c.mu.Lock()
		delete(c.watchers, ch)
		close(ch)
		c.mu.Unlock()
	}()
	return ch
}

func (c *Client) publishLocked(s AccountSnapshot) {
	c.snapshot = s
	for ch := range c.watchers {
		select {
		case <-ch:
		default:
		}
		ch <- s.clone()
	}
}

// UpdateQuote accepts an external broker quote even before a position is opened.
func (c *Client) UpdateQuote(q Quote) error {
	if c.ctx.Err() != nil {
		return ErrClosed
	}
	now := time.Now()
	if strings.TrimSpace(q.Symbol) == "" || !validMargin(q.Ask) || !validMargin(q.Bid) || q.Bid <= 0 || q.Ask < q.Bid || !validMargin(q.Last) || !q.fresh(now, c.maxAge) {
		return errors.New("invalid or stale external quote")
	}
	c.mu.Lock()
	old := c.quotes[q.Symbol]
	if q.At.Before(old.At) {
		c.mu.Unlock()
		return nil
	}
	c.quotes[q.Symbol] = q
	changed := c.book != nil && c.book.quotes[q.Symbol] != nil && (!old.fresh(now, c.maxAge) || old.Bid != q.Bid || old.Ask != q.Ask || old.Last != q.Last)
	c.valuationPending = c.valuationPending || changed
	c.mu.Unlock()
	if changed {
		c.revalue()
	}
	return nil
}

// InvalidateQuotes clears the feed after a disconnect or source epoch change.
func (c *Client) InvalidateQuotes() {
	c.mu.Lock()
	clear(c.quotes)
	c.quoteEpoch++
	c.valuationPending = true
	c.mu.Unlock()
	c.revalue()
}

func (c *Client) expireQuotes(now time.Time) {
	c.mu.Lock()
	changed := false
	for symbol, q := range c.quotes {
		if !q.fresh(now, c.maxAge) {
			delete(c.quotes, symbol)
			changed = changed || (c.book != nil && c.book.quotes[symbol] != nil)
		}
	}
	if changed {
		c.quoteEpoch++
		c.valuationPending = true
	}
	c.mu.Unlock()
	if changed {
		c.revalue()
	}
}

func (c *Client) revalue() {
	c.valuationMu.Lock()
	defer c.valuationMu.Unlock()

	c.mu.Lock()
	book := c.book
	if book == nil || !c.valuationPending {
		c.mu.Unlock()
		return
	}
	c.valuationPending = false
	quoteEpoch, snapshotAt := c.quoteEpoch, c.brokerSnapshotAt
	previous := c.snapshot
	now := time.Now()
	// The broker book and specs are immutable here. Copy only the quote slots
	// before releasing the shared lock, since valuation changes their prices.
	input := *book
	input.quotes = make(map[string]*watchedQuote, len(book.quotes))
	for symbol, watched := range book.quotes {
		quote := *watched
		quote.external = c.quotes[symbol]
		input.quotes[symbol] = &quote
	}
	c.mu.Unlock()

	snap := c.valueAccount(&input, snapshotAt, now)
	if reflect.DeepEqual(snap, previous) {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.book == book && c.quoteEpoch == quoteEpoch {
		c.publishLocked(snap)
	}
}

func (c *Client) valueAccount(l *liveFunds, snapshotAt, now time.Time) AccountSnapshot {
	// Keep the unmodified broker book as a fallback for positions with missing quotes.
	book := l.book
	book.Positions = slices.Clone(book.Positions)
	snap := AccountSnapshot{AccountInfo: l.account, Login: c.loginID, Positions: book.Positions, PendingOrders: book.Orders, Synced: true, SnapshotAt: snapshotAt}
	for symbol, w := range l.quotes {
		snap.RequiredSymbols = append(snap.RequiredSymbols, symbol)
		if !w.external.fresh(now, c.maxAge) {
			w.external = Quote{}
			snap.MissingQuotes = append(snap.MissingQuotes, symbol)
		}
	}
	for i, p := range book.Positions {
		w := l.quotes[p.Symbol]
		if w.external.At.IsZero() {
			continue
		}
		if w.spec.margin.mode >= 32 && w.spec.margin.mode <= 39 && w.external.Last == 0 {
			if !slices.Contains(snap.MissingQuotes, p.Symbol) {
				snap.MissingQuotes = append(snap.MissingQuotes, p.Symbol)
			}
			continue
		}
		profit, ok, err := l.mark(p)
		if err != nil {
			snap.Error = err.Error()
			break
		}
		if ok {
			book.Profit = l.account.rounded(book.Profit + profit - p.Profit)
			book.Positions[i].Profit = profit
			book.Positions[i].SnapshotPrice = w.closePrice(p.Side)
		}
	}
	slices.Sort(snap.RequiredSymbols)
	slices.Sort(snap.MissingQuotes)
	f, err := l.account.calculateFunds(book, l.specs, l.tiers)
	if err != nil {
		snap.Error = err.Error()
	}
	snap.Equity, snap.Margin, snap.FreeMargin = f.equity, f.used, f.free
	if err == nil && f.used > 0 {
		level := math.Round(f.level*100) / 100
		snap.MarginLevel = &level
	}
	if snap.Error == "" && len(snap.MissingQuotes) == 0 {
		snap.StopOutEstimates = l.stopOutEstimates(book, f)
	}
	return snap
}

func (c *Client) invalidateSpecs() {
	c.mu.Lock()
	clear(c.specs)
	c.specGeneration++
	c.mu.Unlock()
}

// A nil cause marks a push-triggered refresh on the same account connection.
func (c *Client) invalidateAccount(cause error) {
	if cause != nil {
		c.invalidateSpecs()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.book = nil
	snap := c.snapshot
	snap.Refreshing = cause == nil
	snap.Synced = false
	if cause != nil {
		snap.Error = cause.Error()
	}
	c.publishLocked(snap)
}

func (c *Client) listenAccount(s *accountSession, ready func()) error {
	view := c.positionFeed.attach(s)
	defer view.detach()
	ctx := c.ctx
	mux, err := newRequestMux(s)
	if err != nil {
		return err
	}
	s.mux = mux
	s.directory.sharedChanges = &c.directoryChanges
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
		view.wake() // Balance, margin and symbol settings may also have changed.
	}
	done := make(chan struct{})
	go func() { defer close(done); mux.read() }()
	stop := context.AfterFunc(ctx, func() { mux.stop(ErrClosed) })
	defer func() { stop(); mux.stop(ErrClosed); <-done }()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		select {
		case <-view.changed:
		default:
		}
		c.mu.Lock()
		generation := c.specGeneration
		c.mu.Unlock()
		book, err := s.loadLiveFunds(ctx, func() {})
		if err != nil {
			return err
		}
		// Retry if a push interleaved with any part of the account refresh,
		// including the balance read that precedes the positions read.
		view.feed.mu.Lock()
		select {
		case <-view.changed:
			view.feed.mu.Unlock()
			continue
		default:
		}
		c.mu.Lock()
		c.book = book
		offset := book.account.serverOffsetSeconds
		if offset >= -14*3600 && offset <= 14*3600 {
			c.brokerOffset.Store(&offset)
		} else {
			c.brokerOffset.Store(nil)
		}
		cacheCurrent := generation == c.specGeneration
		if c.snapshot.Rights != book.account.Rights {
			clear(c.specs)
			c.specGeneration++
		}
		if cacheCurrent {
			for name, spec := range book.specs {
				if _, cached := c.specs[name]; !cached {
					c.specs[name] = spec
				}
			}
		}
		c.brokerSnapshotAt = time.Now()
		c.valuationPending = true
		c.mu.Unlock()
		view.feed.mu.Unlock()
		c.revalue()
		ready()
	wait:
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-mux.done:
				return mux.err
			case <-ticker.C:
				mux.heartbeat(ctx)
			case <-view.changed:
				break wait
			}
		}
		c.invalidateAccount(nil)
	}
	return ctx.Err()
}

package mt5

import (
	"context"
	"crypto/aes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"time"
)

const (
	cmdSymbolUpdate  = 13
	cmdAccountUpdate = 14
	cmdMarginSpreads = 20
)

type fxLeg struct {
	symbol  string
	inverse bool
}

// Prefer the position's own Forex suffix, then the unsuffixed pair.
// Directory order breaks ties between the broker's other Forex symbols.
func conversionPath(directory []byte, s symbolSpec, to string) ([]fxLeg, error) {
	from := s.ProfitCurrency
	if from == to && from != "" {
		return nil, nil
	}
	if len(from) != 3 || len(to) != 3 {
		return nil, fmt.Errorf("%s 缺少 %q 到 %q 的换汇品种", s.Symbol, from, to)
	}
	find := func(base, quote string) (fxLeg, bool) {
		pair := base + quote
		preferred := pair
		if (s.margin.mode == 0 || s.margin.mode == 5) && len(s.Symbol) > 6 {
			preferred += s.Symbol[6:]
		}
		var best string
		for i := 0; i < int(little.Uint32(directory)); i++ {
			row := directory[4+i*symbolDirectorySize:]
			mode := little.Uint32(row[456:])
			if mode != 0 && mode != 5 {
				continue
			}
			name := accountText(row[:64])
			if !strings.HasPrefix(name, pair) {
				continue
			}
			if name == preferred {
				return fxLeg{symbol: name}, true
			}
			if best == "" || name == pair {
				best = name
			}
		}
		return fxLeg{symbol: best}, best != ""
	}
	pair := func(a, b string) (fxLeg, bool) {
		if leg, ok := find(a, b); ok {
			return leg, true
		}
		leg, ok := find(b, a)
		leg.inverse = true
		return leg, ok
	}
	if leg, ok := pair(from, to); ok {
		return []fxLeg{leg}, nil
	}
	if from != "USD" && to != "USD" {
		first, ok1 := pair(from, "USD")
		second, ok2 := pair("USD", to)
		if ok1 && ok2 {
			return []fxLeg{first, second}, nil
		}
	}
	return nil, directoryLookupError{fmt.Errorf("%s 未找到 %s 到 %s 的换汇品种", s.Symbol, from, to)}
}

type watchedQuote struct {
	external Quote
	spec     symbolSpec
	state    quoteState
}

type liveFunds struct {
	account accountInfo
	book    exposure
	specs   map[string]symbolSpec // only positions and outstanding orders enter margin calculation
	tiers   []string
	quotes  map[string]*watchedQuote
	byID    map[uint32]*watchedQuote
	paths   map[string][]fxLeg
}

func (s *accountSession) loadLiveFunds(ctx context.Context, afterBook func()) (*liveFunds, error) {
	header, err := s.snapshotRequest(ctx, cmdAccount)
	if err != nil {
		return nil, err
	}
	a, err := parseAccount(header)
	if err != nil {
		return nil, err
	}
	book, err := s.positions(ctx)
	if err != nil {
		return nil, err
	}
	afterBook()
	tiers, err := leveragePaths(header)
	if err != nil {
		return nil, err
	}
	l := &liveFunds{account: a, book: book, tiers: tiers, specs: book.symbols(), quotes: map[string]*watchedQuote{}, byID: map[uint32]*watchedQuote{}, paths: map[string][]fxLeg{}}
	if len(l.specs) == 0 {
		return l, nil
	}
	if err = s.withSymbolDirectory(ctx, func(dir []byte) error {
		return s.loadLiveFundSymbols(ctx, l, header, dir)
	}); err != nil {
		return nil, err
	}
	return l, nil
}

func (s *accountSession) loadLiveFundSymbols(ctx context.Context, l *liveFunds, header, dir []byte) error {
	l.specs = l.book.symbols()
	clear(l.paths)
	if err := s.loadFundSymbols(ctx, l.specs, dir, header, l.account.MarginMode == 0); err != nil {
		return err
	}
	extra := map[string]symbolSpec{}
	for _, p := range l.book.Positions {
		if _, ok := l.paths[p.Symbol]; ok {
			continue
		}
		spec := l.specs[p.Symbol]
		path, err := conversionPath(dir, spec, l.account.Currency)
		if err != nil {
			return err
		}
		l.paths[p.Symbol] = path
		for _, leg := range path {
			if _, ok := l.specs[leg.symbol]; !ok {
				extra[leg.symbol] = symbolSpec{}
			}
		}
	}
	if len(extra) > 0 {
		if err := s.loadFundSymbols(ctx, extra, dir, header, false); err != nil {
			return err
		}
	}
	add := func(spec symbolSpec) error {
		if spec.Digits > 16 || spec.profitDigits > 8 {
			return fmt.Errorf("%s 报价或盈亏精度无效", spec.Symbol)
		}
		if l.quotes[spec.Symbol] == nil {
			q := &watchedQuote{spec: spec}
			l.quotes[spec.Symbol] = q
			l.byID[spec.ID] = q
		}
		return nil
	}
	for symbol, path := range l.paths {
		if err := add(l.specs[symbol]); err != nil {
			return err
		}
		currency := l.specs[symbol].ProfitCurrency
		for _, leg := range path {
			spec, ok := l.specs[leg.symbol]
			if !ok {
				spec = extra[leg.symbol]
			}
			from, to := spec.BaseCurrency, spec.ProfitCurrency
			if leg.inverse {
				from, to = to, from
			}
			if from != currency {
				return fmt.Errorf("%s 换汇币种与规格不符", leg.symbol)
			}
			currency = to
			if err := add(spec); err != nil {
				return err
			}
		}
		if currency != l.account.Currency {
			return fmt.Errorf("%s 换汇路径未到达 %s", symbol, l.account.Currency)
		}
	}
	return nil
}

func (q watchedQuote) sides() (float64, float64) {
	if !q.external.At.IsZero() {
		return q.external.Bid, q.external.Ask
	}
	return q.state.sides(q.spec)
}

func (q watchedQuote) closePrice(side string) float64 {
	mode := q.spec.margin.mode
	if mode >= 32 && mode <= 39 {
		if !q.external.At.IsZero() {
			return q.external.Last
		}
		return q.state.last / math.Pow10(int(q.spec.Digits))
	}
	bid, ask := q.sides()
	if side == "sell" {
		return ask
	}
	return bid
}

func (l *liveFunds) mark(p position) (float64, bool, error) {
	q := l.quotes[p.Symbol]
	mode := q.spec.margin.mode
	closePrice := q.closePrice(p.Side)
	if closePrice <= 0 {
		closePrice = p.SnapshotPrice
	}
	if closePrice <= 0 {
		return 0, false, nil
	}
	lots, err := p.Lots.Float64()
	if err != nil {
		return 0, false, err
	}
	scale := math.Pow10(int(q.spec.profitDigits))
	round := func(v float64) float64 { return math.Round(v*scale) / scale }
	var profit float64
	switch mode {
	case 1, 33, 35, 36:
		if q.spec.TickSize <= 0 || q.spec.margin.tickValue <= 0 {
			return 0, false, fmt.Errorf("%s 缺少每跳大小或价值", p.Symbol)
		}
		profit = (closePrice - p.OpenPrice) * lots * q.spec.margin.tickValue / q.spec.TickSize
	case 0, 2, 3, 4, 5, 32, 38:
		if !validMargin(p.contractSize) || p.contractSize == 0 {
			return 0, false, fmt.Errorf("%s 持仓合约大小无效", p.Symbol)
		}
		size := lots * p.contractSize
		if mode == 0 || mode == 5 {
			profit = round(closePrice*size) - round(p.OpenPrice*size)
		} else {
			profit = (closePrice - p.OpenPrice) * size
		}
	default:
		return 0, false, fmt.Errorf("%s 暂不支持实时盈亏计算模式 %d", p.Symbol, mode)
	}
	if p.Side == "sell" {
		profit = -profit
	}
	profit = round(profit)
	// WebTerminal rateBuy uses the direct ask or inverse bid. Ordinary
	// Forex chooses the conversion side by position; other modes use P/L sign.
	buyRate := profit > 0
	if (mode == 0 || mode == 5) && q.spec.tradeFlags&1 == 0 {
		buyRate = p.Side == "sell"
	}
	for _, leg := range l.paths[p.Symbol] {
		fx := l.quotes[leg.symbol]
		b, a := fx.sides()
		rate := b
		if buyRate != leg.inverse {
			rate = a
		}
		if rate <= 0 {
			return 0, false, nil
		}
		if leg.inverse {
			profit /= rate
		} else {
			profit *= rate
		}
	}
	if math.IsNaN(profit) || math.IsInf(profit, 0) {
		return 0, false, fmt.Errorf("%s 浮动盈亏无效", p.Symbol)
	}
	return l.account.rounded(profit), true, nil
}

// Mark every position affected by the same row before calculating the
// account totals. This also handles conversion-only ticks and hedged books.
func (l *liveFunds) onQuotes(cmd uint16, body []byte, emit func() error) error {
	return walkQuoteRows(cmd, body, func(id uint32, row []byte) error {
		q := l.byID[id]
		if q == nil {
			return nil
		}
		before := *q
		q.state.apply(cmd, row)
		if q.state.ask == before.state.ask && q.state.bid == before.state.bid && q.state.last == before.state.last {
			return nil
		}
		changed := false
		for i := range l.book.Positions {
			p := &l.book.Positions[i]
			affected := p.Symbol == q.spec.Symbol && q.closePrice(p.Side) > 0 && before.closePrice(p.Side) != q.closePrice(p.Side)
			for _, leg := range l.paths[p.Symbol] {
				affected = affected || leg.symbol == q.spec.Symbol
			}
			if !affected {
				continue
			}
			profit, ok, err := l.mark(*p)
			if err != nil {
				return err
			}
			if ok && profit != p.Profit {
				l.book.Profit = l.account.rounded(l.book.Profit + profit - p.Profit)
				p.Profit = profit
				changed = true
			}
		}
		if changed {
			return emit()
		}
		return nil
	})
}

type fundsLine struct {
	Currency   string   `json:"currency"`
	Equity     float64  `json:"equity"`
	Margin     float64  `json:"margin"`
	FreeMargin float64  `json:"free_margin"`
	Level      *float64 `json:"margin_level"`
}

type fundsOutput struct {
	enc      *json.Encoder
	previous funds
	currency string
}

func (o *fundsOutput) publish(currency string, f funds) error {
	f.level = math.Round(f.level*100) / 100
	if f == o.previous && currency == o.currency {
		return nil
	}
	line := fundsLine{Currency: currency, Equity: f.equity, Margin: f.used, FreeMargin: f.free}
	if f.used > 0 {
		line.Level = &f.level
	}
	if err := writeStreamJSON(o.enc, line); err != nil {
		return err
	}
	o.previous, o.currency = f, currency
	return nil
}

func monitorFunds(ctx context.Context, connect sessionConnector, out, log io.Writer) error {
	output := fundsOutput{enc: json.NewEncoder(out)}
	return monitorStream(ctx, connect, log, "账户资金", func(s *accountSession) error {
		return s.streamFunds(ctx, &output)
	})
}

func (s *accountSession) streamFunds(ctx context.Context, output *fundsOutput) error {
	stop := context.AfterFunc(ctx, func() { s.conn.Close() })
	defer stop()
	block, err := aes.NewCipher(s.key)
	if err != nil {
		return err
	}
	s.conn.SetReadLimit(16 << 20)
	defer func() { s.onPush = nil; s.conn.SetReadLimit(1 << 20) }()
	refresh := errors.New("刷新账户快照")
	for ctx.Err() == nil {
		type quoteFrame struct {
			cmd  uint16
			body []byte
		}
		var pending []quoteFrame
		dirty, bookReady := false, false
		queuedBytes := 0
		s.onPush = func(cmd uint16, body []byte) error {
			switch cmd {
			case cmdSymbolUpdate, cmdMarginSpreads:
				s.invalidateSymbolDirectory()
				dirty = true
			case cmdTradePush, cmdAccountUpdate:
				dirty = true
			case cmdTick, cmdMarketSnapshot:
				if bookReady && !dirty {
					queuedBytes += len(body)
					if queuedBytes > 16<<20 {
						dirty = true
					} else {
						pending = append(pending, quoteFrame{cmd, body})
					}
				}
			}
			return nil
		}
		l, err := s.loadLiveFunds(ctx, func() { bookReady = true })
		s.onPush = nil
		if err != nil {
			return err
		}
		if dirty {
			continue
		}
		// Exness rejects cmd=7 with an empty instrument list. Account
		// notifications and heartbeats work independently of quote subscriptions.
		if len(l.byID) > 0 {
			ids := make([]uint32, 0, len(l.byID))
			for id := range l.byID {
				ids = append(ids, id)
			}
			sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
			if err := s.conn.SetWriteDeadline(time.Now().Add(15 * time.Second)); err != nil {
				return err
			}
			if err := writeCommand(s.conn, block, cmdSubscribe, symbolIDsPayload(ids)); err != nil {
				return err
			}
		}
		emit := func() error {
			f, err := l.account.calculateFunds(l.book, l.specs, l.tiers)
			if err != nil {
				return err
			}
			return output.publish(l.account.Currency, f)
		}
		if err := emit(); err != nil {
			return err
		}
		for _, frame := range pending {
			if err := l.onQuotes(frame.cmd, frame.body, emit); err != nil {
				return err
			}
		}
		err = s.readPushes(ctx, block, func(cmd uint16, body []byte) error {
			switch cmd {
			case cmdTick, cmdMarketSnapshot:
				return l.onQuotes(cmd, body, emit)
			case cmdSymbolUpdate, cmdMarginSpreads:
				s.invalidateSymbolDirectory()
				return refresh
			case cmdTradePush, cmdAccountUpdate:
				return refresh
			}
			return nil
		}, cmdTick, cmdMarketSnapshot, cmdSubscribe, cmdTradePush, cmdAccountUpdate, cmdSymbolUpdate, cmdMarginSpreads)
		if err != refresh {
			return err
		}
	}
	return ctx.Err()
}

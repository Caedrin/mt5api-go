package mt5

import (
	"context"
	"crypto/aes"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"sort"
	"time"

	"github.com/gorilla/websocket"
)

// StreamQuotes subscribes on a dedicated connection. At contains the broker's
// encoded wall time unless BrokerWallTimeQuotes requests conversion to UTC.
func StreamQuotes(ctx context.Context, cfg Config, symbols []string, ready func(), unavailable func(string), emit func(Quote)) error {
	if len(symbols) == 0 || emit == nil {
		return errors.New("empty quote subscription")
	}
	s, err := loginWithOptions(ctx, cfg.Server, cfg.IP, cfg.Login, cfg.Password, http.DefaultClient, websocket.DefaultDialer, cfg.WebTerminal)
	if err != nil {
		return fmt.Errorf("login: %w", err)
	}
	defer s.conn.Close()
	stop := context.AfterFunc(ctx, func() { s.conn.Close() })
	defer stop()
	s.conn.SetReadLimit(16 << 20)
	directory, err := s.snapshotRequest(ctx, cmdSymbolDirectory)
	if err != nil {
		return err
	}
	account, err := s.snapshotRequest(ctx, cmdAccount)
	if err != nil {
		return err
	}
	var quoteOffset time.Duration
	if cfg.BrokerWallTimeQuotes {
		a, err := parseAccount(account)
		if err != nil {
			return err
		}
		if a.serverOffsetSeconds < -14*3600 || a.serverOffsetSeconds > 14*3600 {
			return errors.New("invalid MT5 server time offset")
		}
		quoteOffset = time.Duration(a.serverOffsetSeconds) * time.Second
	}
	specs := make(map[string]symbolSpec)
	aliases := make(map[uint32][]string)
	for _, symbol := range symbols {
		name, id, err := findSymbol(directory, symbol)
		if err != nil {
			if unavailable != nil {
				unavailable(symbol)
			}
			continue
		}
		specs[name] = symbolSpec{}
		if !slices.Contains(aliases[id], symbol) {
			aliases[id] = append(aliases[id], symbol)
		}
	}
	if len(specs) == 0 {
		return errors.New("subscribe: no matching symbols")
	}
	if err := s.loadFundSymbols(ctx, specs, directory, account, false); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	type instrument struct {
		spec  symbolSpec
		state quoteState
	}
	instruments := make(map[uint32]*instrument, len(specs))
	var ids []uint32
	for _, spec := range specs {
		if spec.Digits > 16 || !validMargin(spec.Point) {
			return fmt.Errorf("invalid precision for %s", spec.Symbol)
		}
		instruments[spec.ID] = &instrument{spec: spec}
		ids = append(ids, spec.ID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	block, err := aes.NewCipher(s.key)
	if err != nil {
		return err
	}
	if err = s.conn.SetWriteDeadline(time.Now().Add(15 * time.Second)); err != nil {
		return err
	}
	if err = writeCommand(s.conn, block, cmdSubscribe, symbolIDsPayload(ids)); err != nil {
		return err
	}
	return s.readTimedPushes(ctx, block, func(cmd uint16, body []byte, received time.Time) error {
		if ready != nil {
			ready()
			ready = nil
		}
		if cmd == cmdSubscribe {
			return nil
		}
		return walkQuoteRows(cmd, body, func(id uint32, row []byte) error {
			item := instruments[id]
			if item == nil {
				return nil
			}
			before := item.state
			pushMS := item.state.apply(cmd, row)
			if item.state == before {
				return nil
			}
			bid, ask := item.state.sides(item.spec)
			if bid <= 0 || ask < bid || math.IsNaN(bid) || math.IsNaN(ask) || math.IsInf(bid, 0) || math.IsInf(ask, 0) {
				return nil
			}
			var last float64
			if item.state.lastTime >= max(item.state.bidTime, item.state.askTime) {
				last = item.state.last / math.Pow10(int(item.spec.Digits))
			}
			at := time.UnixMilli(max(item.state.bidTime, item.state.askTime)).UTC().Add(-quoteOffset)
			for _, name := range aliases[id] {
				emit(Quote{Symbol: name, Bid: bid, Ask: ask, Last: last, At: at, ReceivedAt: received, PushTimeMS: pushMS, BidTimeMS: item.state.bidTime, AskTimeMS: item.state.askTime})
			}
			return nil
		})
	}, cmdSubscribe, cmdTick, cmdMarketSnapshot)
}

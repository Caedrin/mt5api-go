package mt5

import (
	"cmp"
	"fmt"
	"slices"
	"sync"
)

// The RPC socket and the account socket can receive the same absolute position
// update but return different snapshots. Each acknowledges it independently.
type positionFeed struct {
	mu          sync.Mutex
	views       map[*positionView]struct{}
	recentDeals [256]Deal
	nextDeal    uint
}
type positionView struct {
	feed     *positionFeed
	readGate chan struct{}
	changed  chan struct{}
	seq      uint64
	pending  map[uint64]positionUpdate
	// Recently acknowledged changes suppress delayed duplicates from the other socket.
	recent     [256]positionUpdate
	nextRecent uint
}
type positionUpdate struct {
	p        Position
	brokerMS int64
	deal     uint64
	seq      uint64
}

func (f *positionFeed) attach(s *accountSession) *positionView {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.views == nil {
		f.views = make(map[*positionView]struct{})
	}
	v := &positionView{feed: f, readGate: make(chan struct{}, 1), changed: make(chan struct{}, 1), pending: make(map[uint64]positionUpdate)}
	f.views[v] = struct{}{}
	s.positionView = v
	return v
}
func (v *positionView) detach() {
	v.feed.mu.Lock()
	defer v.feed.mu.Unlock()
	delete(v.feed.views, v)
}
func (v *positionView) wake() {
	select {
	case v.changed <- struct{}{}:
	default:
	}
}

func (v *positionView) revision() uint64 {
	v.feed.mu.Lock()
	defer v.feed.mu.Unlock()
	return v.seq
}

func (v *positionView) push(body []byte) {
	var batch []positionUpdate
	var fills []Deal
	err := walkTradePush(body, func(op uint32, deal, primary, extraDeals, extra []byte) error {
		if op == 0 {
			fills = appendFill(fills, deal)
			for len(extraDeals) > 0 {
				fills = appendFill(fills, extraDeals[:dealSize])
				extraDeals = extraDeals[dealSize:]
			}
		}
		id := little.Uint64(deal)
		dealMS := int64(little.Uint32(deal[80:]))*1000 + int64(int32(little.Uint32(deal[340:])))
		add := func(row []byte) error {
			// A deal-only event can have an empty position slot.
			if little.Uint64(row) == 0 {
				return nil
			}
			p, err := decodePosition(row)
			if err != nil {
				return err
			}
			if p.Lots.String() != "0" && (p.Symbol == "" || (p.Side != "buy" && p.Side != "sell")) {
				return fmt.Errorf("invalid position update for ticket %d", p.Ticket)
			}
			batch = append(batch, positionUpdate{p: p, brokerMS: max(p.UpdatedMS, dealMS), deal: id})
			return nil
		}
		if err := add(primary); err != nil {
			return err
		}
		for len(extra) > 0 {
			if err := add(extra[:positionSize]); err != nil {
				return err
			}
			extra = extra[positionSize:]
		}
		return nil
	})
	// A truncated or unsupported notification cannot prove that a ticket closed.
	// Leave trade replies intact; the account listener still requests a snapshot.
	if err != nil || (len(batch) == 0 && len(fills) == 0) {
		return
	}
	f := v.feed
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, active := f.views[v]; !active {
		return
	}
	for _, d := range fills {
		var duplicate bool
		for _, prev := range f.recentDeals {
			if prev.Ticket == d.Ticket {
				duplicate = true
				break
			}
		}
		if !duplicate {
			f.recentDeals[f.nextDeal%uint(len(f.recentDeals))] = d
			f.nextDeal++
		}
	}
	for _, update := range batch {
		for view := range f.views {
			if view.alreadyApplied(update) {
				continue
			}
			view.seq++
			update.seq = view.seq
			view.pending[update.p.Ticket] = update
			view.wake()
		}
	}
}

func (u positionUpdate) supersedes(next positionUpdate) bool {
	if u.brokerMS != next.brokerMS {
		return u.brokerMS > next.brokerMS
	}
	if u.deal != 0 && next.deal != 0 && u.deal != next.deal {
		return u.deal > next.deal
	}
	return u.p == next.p
}

func (v *positionView) alreadyApplied(next positionUpdate) bool {
	if prev, ok := v.pending[next.p.Ticket]; ok {
		return prev.supersedes(next)
	}
	for off := uint(0); off < uint(len(v.recent)) && off < v.nextRecent; off++ {
		prev := v.recent[(v.nextRecent-1-off)%uint(len(v.recent))]
		if prev.p.Ticket == next.p.Ticket {
			return prev.supersedes(next)
		}
	}
	return false
}

func (v *positionView) acknowledge(change positionUpdate) {
	delete(v.pending, change.p.Ticket)
	v.recent[v.nextRecent%uint(len(v.recent))] = change
	v.nextRecent++
}

// Called while readGate is held, so a delayed older read cannot retire a
// correction after another read has advanced this session.
func (v *positionView) merge(book *exposure, started uint64) {
	v.feed.mu.Lock()
	defer v.feed.mu.Unlock()

	if len(v.pending) == 0 {
		return
	}
	seen := make(map[uint64]bool, len(book.Positions))
	positions := book.Positions[:0]
	for _, raw := range book.Positions {
		seen[raw.Ticket] = true
		change, ok := v.pending[raw.Ticket]
		if !ok {
			positions = append(positions, raw)
			continue
		}
		p := change.p
		matched := raw.Symbol == p.Symbol && raw.Side == p.Side && raw.Lots == p.Lots && raw.UpdatedMS >= p.UpdatedMS
		if change.seq <= started && (matched || (change.brokerMS > 0 && raw.UpdatedMS > change.brokerMS)) {
			v.acknowledge(change)
			if raw.Lots.String() != "0" {
				positions = append(positions, raw)
			}
		} else if p.Lots.String() != "0" {
			positions = append(positions, p)
		}
	}
	from := len(positions)
	for ticket, change := range v.pending {
		if seen[ticket] {
			continue
		}
		if change.p.Lots.String() != "0" {
			positions = append(positions, change.p)
		} else if change.seq <= started {
			v.acknowledge(change)
		}
	}
	slices.SortFunc(positions[from:], func(a, b Position) int {
		return cmp.Compare(a.Ticket, b.Ticket)
	})
	book.Positions = positions
	book.Profit, book.Swap = 0, 0
	for _, p := range positions {
		book.Profit += p.Profit
		book.Swap += p.Swap
	}
}

// PushedOrderDeals returns execution evidence already received on the account
// or trading socket. Callers must verify the reported deal and total volume.
func (c *Client) PushedOrderDeals(order uint64, comment string) []Deal {
	if order == 0 || comment == "" {
		return nil
	}
	f := &c.positionFeed
	f.mu.Lock()
	defer f.mu.Unlock()
	var deals []Deal
	for _, d := range f.recentDeals {
		if d.Order == order && d.Comment == comment {
			deals = append(deals, d)
		}
	}
	return deals
}

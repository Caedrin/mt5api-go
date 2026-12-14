package mt5

import "math"

// StopOutEstimate is relative to the Bid (falling market) or Ask (rising market)
// in the same account valuation.
type StopOutEstimate struct {
	Price, Distance float64
}

func (l *liveFunds) stopOutEstimates(book exposure, f funds) map[string]StopOutEstimate {
	room := f.equity - l.account.StopOut
	switch l.account.ThresholdUnit {
	case 0:
		room = f.equity - f.used*l.account.StopOut/100
	case 1:
	default:
		return nil
	}

	positions := make(map[string][]position)
	conversion := make(map[string]bool)
	for _, p := range book.Positions {
		mode := l.quotes[p.Symbol].spec.margin.mode
		if mode < 32 || mode > 39 {
			positions[p.Symbol] = append(positions[p.Symbol], p)
		}
		if l.account.ThresholdUnit == 0 && f.used > 0 && p.Side == "buy" && l.specs[p.Symbol].margin.flags&8 != 0 {
			room -= p.Profit
		}
		for _, leg := range l.paths[p.Symbol] {
			conversion[leg.symbol] = true
		}
	}
	var estimates map[string]StopOutEstimate
	for symbol, group := range positions {
		// Moving a conversion symbol would change other positions' FX rates too.
		if conversion[symbol] {
			continue
		}
		estimate, ok := l.stopOutForSymbol(symbol, group, f, room)
		if ok {
			if estimates == nil {
				estimates = make(map[string]StopOutEstimate)
			}
			estimates[symbol] = estimate
		}
	}
	return estimates
}

func (l *liveFunds) stopOutForSymbol(symbol string, positions []position, f funds, room float64) (StopOutEstimate, bool) {
	risk := *l
	risk.quotes = make(map[string]*watchedQuote, len(l.quotes))
	for name, quote := range l.quotes {
		risk.quotes[name] = quote
	}
	q := *l.quotes[symbol]
	risk.quotes[symbol] = &q
	bid, ask := q.external.Bid, q.external.Ask
	if bid <= 0 || ask < bid || q.external.At.IsZero() {
		return StopOutEstimate{}, false
	}

	// The account margin model uses entry prices and broker margin rates for
	// existing positions. A price-only scenario leaves those inputs in place.
	reached := func(move float64) bool {
		q.external.Bid, q.external.Ask = bid+move, ask+move
		remaining := room
		for _, p := range positions {
			if l.account.ThresholdUnit == 0 && f.used > 0 && p.Side == "buy" && q.spec.margin.flags&8 != 0 {
				continue
			}
			profit, ok, err := risk.mark(p)
			if err != nil || !ok {
				return false
			}
			remaining += profit - p.Profit
		}
		return remaining <= 0
	}
	var long, short bool
	for _, p := range positions {
		if l.account.ThresholdUnit == 0 && f.used > 0 && p.Side == "buy" && q.spec.margin.flags&8 != 0 {
			continue
		}
		long = long || p.Side == "buy"
		short = short || p.Side == "sell"
	}
	if room <= 0 {
		if long && !short {
			return StopOutEstimate{Price: bid}, true
		}
		if short && !long {
			return StopOutEstimate{Price: ask}, true
		}
		return StopOutEstimate{}, false
	}

	tick := math.Pow10(-int(q.spec.Digits))
	down := bid - tick
	var best StopOutEstimate
	if long && down > 0 && reached(-down) {
		distance := stopOutDistance(down, tick, func(d float64) bool { return reached(-d) })
		best = StopOutEstimate{Price: math.Max(tick, bid-distance), Distance: distance}
	}

	// Find an upper bracket with bounded work. Leave a tighter lower-side
	// result in place if the upward scenario cannot reach it.
	up := bid
	for i := 0; short && i < 20; i++ {
		if best.Price > 0 {
			up = math.Min(up, best.Distance)
		}
		if reached(up) {
			distance := stopOutDistance(up, tick, reached)
			if best.Price == 0 || distance < best.Distance {
				best = StopOutEstimate{Price: ask + distance, Distance: distance}
			}
			break
		}
		if best.Price > 0 && up >= best.Distance {
			break
		}
		up *= 2
	}
	return best, best.Price > 0
}

func stopOutDistance(unsafe, tick float64, reached func(float64) bool) float64 {
	safe := 0.0
	for i := 0; i < 48 && unsafe-safe > tick/4; i++ {
		mid := safe + (unsafe-safe)/2
		if reached(mid) {
			unsafe = mid
		} else {
			safe = mid
		}
	}
	return unsafe
}

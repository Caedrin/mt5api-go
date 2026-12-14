package mt5

import (
	"math"
	"testing"
	"time"
)

func TestStopOutUsesAccountThresholdAndCloseSide(t *testing.T) {
	const bid, ask, equity, margin = 3642.044, 3642.184, 25299.86, 237.62
	spec := symbolSpec{Digits: 3, profitDigits: 2, margin: marginSpec{mode: 2}}
	now := time.Now()
	for _, tc := range []struct {
		name, side                        string
		unit                              uint32
		threshold, limit, reference, sign float64
	}{
		{"zero percent", "buy", 0, 0, 0, bid, -1},
		{"twenty percent", "buy", 0, 20, margin * .2, bid, -1},
		{"money and short", "sell", 1, 200, 200, ask, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := liveFunds{
				account: accountInfo{Digits: 2, ThresholdUnit: tc.unit, StopOut: tc.threshold},
				quotes:  map[string]*watchedQuote{"XAUUSD": {spec: spec, external: Quote{Bid: bid, Ask: ask, At: now}}},
				specs:   map[string]symbolSpec{"XAUUSD": spec},
			}
			p := position{Symbol: "XAUUSD", Side: tc.side, Lots: "1.13", contractSize: 100, OpenPrice: 3700}
			var err error
			p.Profit, _, err = l.mark(p)
			if err != nil {
				t.Fatal(err)
			}
			book := exposure{Positions: []position{p}}
			f := funds{equity: equity, used: margin}
			got, ok := l.stopOutEstimates(book, f)["XAUUSD"]
			distance := (equity - tc.limit) / 113
			if !ok || math.Abs(got.Distance-distance) > .001 || math.Abs(got.Price-(tc.reference+tc.sign*got.Distance)) > 1e-9 {
				t.Fatalf("got %+v, want distance about %.6f from %.3f", got, distance, tc.reference)
			}
			l.account.ThresholdUnit = 2
			if len(l.stopOutEstimates(book, f)) > 0 {
				t.Fatal("unknown threshold mode produced an estimate")
			}
		})
	}
}

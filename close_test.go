package mt5

import (
	"encoding/json"
	"testing"
)

func TestPrepareCloseVolumeAndSide(t *testing.T) {
	p := position{Ticket: 88, Symbol: "GOLD#", Side: "sell", Lots: "0.06"}
	spec := goldOrderSpec()
	spec.TradeMode = "close_only"
	for _, tc := range []struct {
		units uint64
		want  json.Number
	}{
		{0, "0.06"}, {2_000_000, "0.02"}, {6_000_000, "0.06"},
		{6_000_001, "0.06000001"}, {1_500_000, "0.015"},
	} {
		order, err := prepareClose(spec, p, tc.units)
		if err != nil || order.PositionID != p.Ticket || order.Side != "buy" || order.Lots != tc.want {
			t.Fatalf("close %d: %+v, %v", tc.units, order, err)
		}
	}
	spec = goldOrderSpec()
	spec.ExecutionMode = "exchange"
	p.SnapshotPrice = 7.5
	order, err := prepareClose(spec, p, 0)
	if err != nil || order.action != 4 || little.Uint64(order.payload(1)[112:]) != 0 || order.PositionID != p.Ticket {
		t.Fatalf("exchange close: %+v, %v", order, err)
	}
}

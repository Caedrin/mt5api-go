package mt5

import (
	"math"
	"testing"
	"time"
)

func historyFrame(fills, orders [][]byte) []byte {
	body := little.AppendUint32(nil, uint32(len(fills)))
	for _, r := range fills {
		body = append(body, r...)
	}
	body = little.AppendUint32(body, uint32(len(orders)))
	for _, r := range orders {
		body = append(body, r...)
	}
	return body
}

func historyOrderFixture(ticket uint64, state uint32) []byte {
	r := make([]byte, orderSize)
	little.PutUint64(r, ticket)
	putSymbolText(r[72:], "GOLD#")
	little.PutUint64(r[204:], 4_000_000)
	little.PutUint32(r[220:], state)
	return r
}

func TestHistoricalExecutionByOrder(t *testing.T) {
	const ticket = uint64(9007199254740993)
	first := fillFixture(202, 1)
	little.PutUint64(first[72:], ticket)
	little.PutUint64(first[192:], 1_000_000)
	little.PutUint64(first[160:], math.Float64bits(3735.32))
	little.PutUint64(first[168:], math.Float64bits(3877.01))
	second := append([]byte(nil), first...)
	little.PutUint64(second, 203)
	little.PutUint32(second[340:], 322)
	little.PutUint64(second[192:], 3_000_000)
	little.PutUint64(second[160:], math.Float64bits(3736.32))
	service := append([]byte(nil), first...)
	little.PutUint64(service, 204)
	little.PutUint32(service[152:], 2) // balance movement
	other := fillFixture(ticket, 1)    // deal ID matches, order ID does not
	rows := [][]byte{other, second, first, service, first}
	body := historyFrame(rows, [][]byte{historyOrderFixture(123, 2), historyOrderFixture(ticket, 4)})
	h, err := parseOrderHistory(append(body, 0, 0), ticket, "")
	if err != nil {
		t.Fatal(err)
	}
	if !h.Found || h.Order == nil || h.Order.State != "filled" || h.Note != "" || h.FilledLots == nil || *h.FilledLots != "0.04" ||
		h.AveragePrice == nil || *h.AveragePrice != 3736.07 || len(h.Deals) != 2 || h.Deals[0].Ticket != 202 || h.Deals[0].Price != 3735.32 || h.Deals[1].Lots != "0.03" {
		t.Fatalf("unexpected summary: %+v", h)
	}
	h, err = parseOrderHistory(historyFrame(rows, nil), ticket, "")
	if err != nil || !h.Found || h.Order != nil || h.AveragePrice == nil || *h.AveragePrice != 3736.07 {
		t.Fatalf("deal-only result: %+v %v", h, err)
	}
}

func TestHistoricalOrderWithNoDeals(t *testing.T) {
	for _, tc := range []struct {
		status    uint32
		found     bool
		knownZero bool
	}{
		{2, true, true},  // canceled order
		{4, true, false}, // filled, but the server didn't return its deals
		{0, false, false},
	} {
		var orders [][]byte
		if tc.found {
			orders = [][]byte{historyOrderFixture(123, tc.status)}
		}
		h, err := parseOrderHistory(historyFrame(nil, orders), 123, "")
		if err != nil || h.Found != tc.found || h.AveragePrice != nil || (h.FilledLots != nil) != tc.knownZero || tc.knownZero && *h.FilledLots != "0" {
			t.Fatalf("unexpected result %+v, %v", h, err)
		}
		if tc.status == 4 && h.Note == "" {
			t.Fatal("missing incomplete-history notice")
		}
	}
}

func TestHistoryBoundaries(t *testing.T) {
	body := historyFrame([][]byte{fillFixture(1, 0)}, [][]byte{historyOrderFixture(123, 4)})
	for _, invalid := range [][]byte{body[:2], body[:dealSize], body[:4+dealSize+2], body[:len(body)-1], append(body, 1)} {
		if _, err := parseOrderHistory(invalid, 123, ""); err == nil {
			t.Fatal("accepted malformed history")
		}
	}
	p, err := historyRange("2026-11-19", "2026-11-19")
	want := time.Date(2026, 11, 19, 0, 0, 0, 0, time.UTC).Unix()
	if err != nil || int64(little.Uint32(p)) != want || int64(little.Uint32(p[4:])) != want+86399 {
		t.Fatal("incorrect inclusive dates")
	}
	if _, err := historyRange("2026-11-20", "2026-11-19"); err == nil {
		t.Fatal("accepted inverted date range")
	}
}

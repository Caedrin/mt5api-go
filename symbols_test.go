package mt5

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"strings"
	"testing"
	"unicode/utf16"
)

func TestGoldMarginGroupWireLayout(t *testing.T) {
	// Encode in wire order independently of the implementation's offsets.
	type marginFields struct {
		volumeLimit                    uint64
		flags                          uint32
		initial, maintenance           float64
		initialRates, maintenanceRates [8]float64
		liquidity, hedged              float64
	}
	writeGroup := func(row []byte, path string, fields marginFields) {
		t.Helper()
		putSymbolText(row, path)
		var buf bytes.Buffer
		if err := binary.Write(&buf, binary.LittleEndian, fields); err != nil {
			t.Fatal(err)
		}
		copy(row[360:], buf.Bytes())
	}
	body := make([]byte, 4+symbolSpecSize)
	little.PutUint32(body, 1)
	rec := body[4:]
	putSymbolText(rec, "GOLD#")
	base := marginFields{volumeLimit: math.MaxUint64, flags: 4, initial: 100, maintenance: 80,
		initialRates: [8]float64{1, 2, 3, 4, 5, 6, 7, 8}, maintenanceRates: [8]float64{.5, .6, .7, .8, .9, 1, 1.1, 1.2},
		liquidity: .75, hedged: 25}
	writeGroup(rec[1536:], "Metals\\GOLD#", base)
	account := make([]byte, 820+2*groupSymbolSize)
	little.PutUint32(account[816:], 2)
	inherit := marginFields{flags: math.MaxUint32, initial: math.MaxFloat64, maintenance: math.MaxFloat64, hedged: math.MaxFloat64}
	for i := range inherit.initialRates {
		inherit.initialRates[i] = math.MaxFloat64
		inherit.maintenanceRates[i] = math.MaxFloat64
	}
	first := inherit
	first.initialRates[1] = .45
	writeGroup(account[820:], "*", first)
	second := inherit
	second.maintenanceRates[1] = 0 // use initial rate for sell positions
	writeGroup(account[820+groupSymbolSize:], "Metals\\*", second)
	spec, err := parseSymbolSpec(body, account, "GOLD#", 0)
	if err != nil {
		t.Fatal(err)
	}
	m := spec.margin
	wantInitial, wantMaintenance := base.initialRates, base.maintenanceRates
	wantInitial[1], wantMaintenance[1] = .45, 0
	if m.flags != 4 || m.initial != 100 || m.maintenance != 80 || m.hedged != 25 ||
		m.initialRate != wantInitial || m.maintenanceRate != wantMaintenance || m.sideRate(1, false) != .45 {
		t.Fatalf("decoded GOLD# margin group incorrectly: %+v", m)
	}
}

func putSymbolText(dst []byte, value string) {
	for i, r := range utf16.Encode([]rune(value)) {
		little.PutUint16(dst[2*i:], r)
	}
}

func TestSwapRulesFromSymbolAndAccountGroup(t *testing.T) {
	body := make([]byte, 4+symbolSpecSize)
	little.PutUint32(body, 1)
	putSymbolText(body[4:], "GOLD#")
	base := body[4+1536:]
	putSymbolText(base, "Metals\\GOLD#")
	setRate := func(row []byte, at int, v float64) { little.PutUint64(row[at:], math.Float64bits(v)) }
	little.PutUint32(base[540:], 1)
	setRate(base, 544, -7.5)
	setRate(base, 552, 2.25)
	little.PutUint32(base[560:], 3)
	rates := []float64{0, 1, 1, 3, 1, 1, 0}
	for i, rate := range rates {
		setRate(base, 572+8*i, rate)
	}
	account := make([]byte, 820+groupSymbolSize)
	little.PutUint32(account[816:], 1)
	rule := account[820:]
	putSymbolText(rule, "Metals\\*")
	little.PutUint32(rule[540:], math.MaxUint32)
	setRate(rule, 544, math.MaxFloat64)
	setRate(rule, 552, 0)
	little.PutUint32(rule[560:], math.MaxInt32)
	for i := range rates {
		setRate(rule, 572+8*i, math.MaxFloat64)
	}
	spec, err := parseSymbolSpec(body, account, "GOLD#", 0)
	if err != nil || spec.SwapType != "InPoints" || spec.SwapLong != -7.5 || spec.SwapShort != 0 || spec.ThreeDaysSwap != "Wednesday" || !slices.Equal(spec.SwapRates, rates) {
		t.Fatalf("effective swap rules: %+v, %v", spec, err)
	}
	little.PutUint32(rule[540:], 0)
	spec, err = parseSymbolSpec(body, account, "GOLD#", 0)
	if err != nil || spec.SwapType != "SwapNone" || spec.SwapLong != 0 || spec.SwapShort != 0 {
		t.Fatalf("disabled swap: %+v, %v", spec, err)
	}
}

func TestSymbolDirectory(t *testing.T) {
	body := make([]byte, 4+symbolDirectorySize+16)
	little.PutUint32(body, 1)
	putSymbolText(body[4:], "XAUUSDm")
	little.PutUint32(body[4+196:], 88)
	for _, directory := range [][]byte{body, body[:len(body)-16]} {
		name, id, err := findSymbol(directory, "xauusdm")
		if err != nil || name != "XAUUSDm" || id != 88 {
			t.Fatalf("directory lookup returned %q, %d, %v", name, id, err)
		}
		if _, _, err := findSymbol(directory, "XAUUSD"); err == nil || !strings.Contains(err.Error(), "XAUUSDm") {
			t.Fatalf("expected suffix suggestion, got %v", err)
		}
	}
	if _, _, err := findSymbol(body[:len(body)-1], "XAUUSDm"); err == nil {
		t.Fatal("accepted truncated trailer")
	}
}

func TestSymbolSpecAppliesAccountRules(t *testing.T) {
	body := make([]byte, 4+symbolSpecSize)
	little.PutUint32(body, 1)
	rec := body[4:]
	putSymbolText(rec, "XAUUSD")
	little.PutUint32(rec[1412:], 72)
	little.PutUint64(rec[1456:], math.Float64bits(100))
	base := rec[1536:2164]
	putSymbolText(base, `Pro\Forex\XAUUSD`)
	little.PutUint32(base[264:], 4)
	little.PutUint32(base[268:], 10)
	little.PutUint32(base[280:], 3)
	little.PutUint32(base[288:], 1)
	little.PutUint64(base[336:], 1_000_000)
	little.PutUint64(base[344:], 20_000_000_000)
	little.PutUint64(base[352:], 1_000_000)

	account := make([]byte, 820+3*groupSymbolSize)
	little.PutUint32(account[1:], 4)
	little.PutUint32(account[816:], 3)
	first := account[820:]
	putSymbolText(first, "*")
	little.PutUint32(first[264:], 1)
	last := first[groupSymbolSize:]
	putSymbolText(last, `Pro\*,Other\*`)
	little.PutUint32(last[264:], math.MaxUint32)
	little.PutUint32(last[268:], math.MaxInt32)
	little.PutUint32(last[276:], 2)
	little.PutUint32(last[280:], 2)
	little.PutUint32(last[288:], math.MaxUint32)
	little.PutUint64(last[344:], 5_000_000_000)
	little.PutUint64(last[352:], math.MaxUint64)
	excluded := last[groupSymbolSize:]
	putSymbolText(excluded, `*,!Pro\Forex\*`)

	got, err := parseSymbolSpec(body, account, "XAUUSD", 72)
	if err != nil {
		t.Fatal(err)
	}
	if got.TradeMode != "full" || got.ExecutionMode != "market" || got.StopsLevel != 10 || !got.AccountTradeDisabled {
		t.Fatalf("incorrect effective trade rules: %+v", got)
	}
	if got.MinLots != "0.01" || got.MaxLots != "50" || got.LotStep != "0.01" || got.ContractSize != 100 {
		t.Fatalf("incorrect volume or contract: %+v", got)
	}
	if !slices.Equal(got.MarketFillPolicies, []string{"IOC"}) {
		t.Fatalf("unexpected effective fill policies: %v", got.MarketFillPolicies)
	}
	if _, err := parseSymbolSpec(body, account, "XAUUSD", 73); err == nil {
		t.Fatal("accepted another symbol's specification")
	}
	if _, err := parseSymbolSpec(body, account[:len(account)-1], "XAUUSD", 72); err == nil {
		t.Fatal("accepted truncated group rules")
	}
}

func TestMarketFillPolicies(t *testing.T) {
	for _, tc := range []struct {
		mode  string
		flags uint32
		want  []string
	}{
		{"market", 3, []string{"FOK", "IOC"}},
		{"market", 4, []string{}}, // BOC is only for passive orders.
		{"exchange", 0, []string{"RETURN"}},
		{"exchange", 1, []string{"FOK", "RETURN"}},
		{"instant", 0, []string{"FOK", "IOC", "RETURN"}},
		{"request", 0, []string{"FOK", "IOC", "RETURN"}},
	} {
		spec := symbolSpec{ExecutionMode: tc.mode, TradeMode: "full", fillFlags: tc.flags, orderFlags: orderFlagMarket}
		if got := spec.marketFillPolicies(); got == nil || !slices.Equal(got, tc.want) {
			t.Errorf("%s flags=%d: got %v, want %v", tc.mode, tc.flags, got, tc.want)
		}
		spec.orderFlags = 0
		if got := spec.marketFillPolicies(); len(got) != 0 {
			t.Errorf("market orders disabled: got %v", got)
		}
	}
}

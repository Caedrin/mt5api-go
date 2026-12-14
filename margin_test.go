package mt5

import (
	"bytes"
	"context"
	"crypto/aes"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
)

func TestFundsSpecsOnWebSocket(t *testing.T) {
	directory := make([]byte, 4+2*symbolDirectorySize)
	records := make([]byte, 4+2*symbolSpecSize)
	little.PutUint32(directory, 2)
	little.PutUint32(records, 2)
	for i, name := range []string{"GOLD#", "EURUSD"} {
		d := directory[4+i*symbolDirectorySize:]
		r := records[4+(1-i)*symbolSpecSize:] // responses need not be in request order
		putSymbolText(d, name)
		putSymbolText(r, name)
		little.PutUint32(d[196:], uint32(i+1))
		little.PutUint32(r[1412:], uint32(i+1))
		little.PutUint32(r[1468:], 4)
	}
	block, _ := aes.NewCipher(handshakeKey[:])
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		for _, step := range []struct {
			cmd         uint16
			want, reply []byte
		}{
			{cmdSymbolDirectory, nil, directory}, {cmdSymbolSpec, symbolIDsPayload([]uint32{1, 2}), records},
			{20, symbolIDsPayload([]uint32{1, 2}), []byte{1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0}},
		} {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				t.Error(err)
				return
			}
			data, err := decodeFrame(block, msg)
			if err != nil || len(data) < 4 || little.Uint16(data[2:]) != step.cmd || !bytes.Equal(data[4:], step.want) {
				t.Errorf("unexpected cmd %d request", step.cmd)
				return
			}
			reply := make([]byte, 5)
			little.PutUint16(reply[2:], step.cmd)
			if err := conn.WriteMessage(websocket.BinaryMessage, encodeFrame(block, append(reply, step.reply...))); err != nil {
				t.Error(err)
				return
			}
		}
	}))
	defer srv.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	session := accountSession{conn: conn, key: handshakeKey[:]}
	book := exposure{Positions: []position{{Symbol: "GOLD#"}, {Symbol: "EURUSD"}}, pending: []marginOrder{{symbol: "GOLD#"}}}
	specs, err := session.fundsSpecs(context.Background(), book, make([]byte, 816), 0)
	if err != nil || len(specs) != 2 || specs["EURUSD"].ID != 2 || specs["GOLD#"].margin.mode != 4 || specs["GOLD#"].margin.spreadRules {
		t.Fatal(specs, err)
	}
}

func TestHedgedGoldSnapshot(t *testing.T) {
	account := accountInfo{MarginMode: 2, FreeMarginMode: 1, Currency: "USD", Digits: 2,
		Balance: 1000, Credit: 10, Commission: -1, ProfitMode: 3, BlockedProfit: 2, Leverage: 100}
	spec := symbolSpec{Symbol: "GOLD#", Path: "Metals\\GOLD#", ContractSize: 100, MarginCurrency: "USD",
		margin: marginSpec{mode: 4, initialRate: [8]float64{1, 1, 1}}}
	// Two buys at 3000 and 3100; one sell at 3200. The last quote must
	// not replace the volume-weighted entry price in the margin formula.
	book := exposure{Profit: 6, Swap: -1, Positions: []position{
		{Symbol: "GOLD#", Side: "buy", Lots: "0.01", OpenPrice: 3000, SnapshotPrice: 3300, Profit: 4},
		{Symbol: "GOLD#", Side: "buy", Lots: "0.01", OpenPrice: 3100, Profit: 3},
		{Symbol: "GOLD#", Side: "sell", Lots: "0.01", OpenPrice: 3200, Profit: -1, Swap: -1},
	}}
	for _, tc := range []struct {
		name                         string
		flags                        uint32
		hedge, used, free, numerator float64
	}{
		{"uncovered volume", 0, 0, 30.50, 981.50, 1012},
		{"hedged contract", 0, 50, 46, 966, 1012},
		{"larger leg", 4, 0, 61, 951, 1012},
		{"excluded long profit", 8, 0, 30.50, 974.50, 1005},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec.margin.flags = tc.flags
			spec.margin.hedged = tc.hedge
			f, err := account.calculateFunds(book, map[string]symbolSpec{spec.Symbol: spec}, nil)
			if err != nil || !f.equityKnown || f.equity != 1012 || f.used != tc.used || f.free != tc.free || math.Abs(f.level-tc.numerator/tc.used*100) > 1e-8 {
				t.Fatalf("funds %+v, error %v", f, err)
			}
		})
	}
}

func TestFundsFromWireWithPendingOrder(t *testing.T) {
	header := make([]byte, 820+groupSymbolSize+16+4)
	little.PutUint32(header[744:], 2)
	little.PutUint32(header[748:], 3) // use floating losses only
	little.PutUint32(header[89:], 2)
	putSymbolText(header[25:], "USD")
	little.PutUint64(header[9:], math.Float64bits(1000))
	little.PutUint32(header[93:], 100)
	little.PutUint32(header[816:], 1)
	rule := header[820:]
	putSymbolText(rule, "FX\\*")
	little.PutUint64(rule[388:], math.Float64bits(math.MaxFloat64))
	little.PutUint64(rule[452:], math.Float64bits(0.5))
	little.PutUint64(rule[388+2*8:], math.Float64bits(0.25))
	a, err := parseAccount(header)
	if err != nil {
		t.Fatal(err)
	}
	tiers, err := leveragePaths(header)
	if err != nil || len(tiers) != 0 {
		t.Fatal(tiers, err)
	}

	body := make([]byte, 4+symbolSpecSize)
	little.PutUint32(body, 1)
	r := body[4:]
	putSymbolText(r, "EURUSD")
	putSymbolText(r[1340:], "EUR")
	putSymbolText(r[1536:], "FX\\EURUSD")
	little.PutUint64(r[1456:], math.Float64bits(100000))
	little.PutUint64(r[1536+388:], math.Float64bits(1))
	s, err := parseSymbolSpec(body, header, "EURUSD", 0)
	if err != nil {
		t.Fatal(err)
	}
	raw := make([]byte, 4+positionSize+4+orderSize)
	little.PutUint32(raw, 1)
	pos := raw[4:]
	putSymbolText(pos[24:], "EURUSD")
	little.PutUint64(pos[124:], 100000000)
	little.PutUint64(pos[148:], math.Float64bits(1.1))
	little.PutUint64(pos[132:], math.Float64bits(30))
	little.PutUint32(pos[positionSize:], 1)
	order := pos[positionSize+4:]
	putSymbolText(order[72:], "EURUSD")
	little.PutUint32(order[148:], 2)
	little.PutUint64(order[212:], 20000000)
	little.PutUint64(order[336:], math.Float64bits(1.2))
	p, err := parseExposure(raw)
	if err != nil {
		t.Fatal(err)
	}
	f, err := a.calculateFunds(p, map[string]symbolSpec{s.Symbol: s}, tiers)
	// Maintenance margin 550 USD, pending buy limit reserves 60 USD.
	if err != nil || f.equity != 1030 || f.used != 610 || f.free != 390 {
		t.Fatalf("funds %+v, error %v", f, err)
	}
	var out bytes.Buffer
	a.printFunds(&out, p, f, err)
	if !strings.Contains(out.String(), "168.85%") {
		t.Fatal(out.String())
	}
}

func TestNettingPendingMargin(t *testing.T) {
	a := accountInfo{MarginMode: 0, FreeMarginMode: 1, Currency: "USD", Digits: 2, Balance: 1000, Leverage: 10}
	s := symbolSpec{Symbol: "S", MarginCurrency: "USD", ContractSize: 100, margin: marginSpec{mode: 4, initialRate: [8]float64{1, 1, 1, 1}}}
	p := exposure{Positions: []position{{Symbol: "S", Side: "buy", Lots: "1", OpenPrice: 20, contractSize: 50}},
		Orders: 1, pending: []marginOrder{{symbol: "S", kind: 3, units: 300000000, price: 25, contractSize: 100}}}
	f, err := a.calculateFunds(p, map[string]symbolSpec{"S": s}, nil)
	// Buy position reserves 100. The 3-lot sell limit nets against one
	// lot and requires (3-1)*250 = 500 on the larger side.
	if err != nil || f.used != 500 || f.free != 500 {
		t.Fatal(f, err)
	}
}

func TestFundsMissingRateAndTier(t *testing.T) {
	a := accountInfo{MarginMode: 2, FreeMarginMode: 1, Currency: "USD", Digits: 2, Balance: 200, Leverage: 100}
	s := symbolSpec{Symbol: "FX", Path: "Group\\FX", ContractSize: 100, MarginCurrency: "EUR", margin: marginSpec{initialRate: [8]float64{1, 1}}}
	book := exposure{Profit: 2, Positions: []position{{Symbol: "FX", Side: "buy", Lots: "1"}}}
	specs := map[string]symbolSpec{"FX": s}
	f, err := a.calculateFunds(book, specs, nil)
	if err == nil || !strings.Contains(err.Error(), "汇率") || !f.equityKnown || f.equity != 202 {
		t.Fatal(f, err)
	}
	book.Positions[0].marginRate = 1.2
	header := make([]byte, 816+20+300+32)
	little.PutUint32(header[816+16:], 1)
	putSymbolText(header[836:], "Group\\*")
	little.PutUint32(header[836+296:], 1)
	tiers, err := leveragePaths(header)
	if err != nil {
		t.Fatal(err)
	}
	f, err = a.calculateFunds(book, specs, tiers)
	if err == nil || !strings.Contains(err.Error(), "阶梯") || !f.equityKnown {
		t.Fatal(f, err)
	}
	if _, err := leveragePaths(header[:len(header)-1]); err == nil {
		t.Fatal("accepted truncated tier")
	}
}

package mt5

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

const cmdRates = 11

// Timeframe identifies a WebTerminal chart period.
type Timeframe uint16

const (
	TimeframeM1  Timeframe = 1
	TimeframeM5  Timeframe = 5
	TimeframeM15 Timeframe = 15
	TimeframeM30 Timeframe = 30
	TimeframeH1  Timeframe = 0x4001
	TimeframeH4  Timeframe = 0x4004
	TimeframeD1  Timeframe = 0x4018
	TimeframeW1  Timeframe = 0x8001
	TimeframeMN1 Timeframe = 0xc001
)

type Bar struct {
	Time                   time.Time // Bar opening time from the WebTerminal, represented in UTC.
	Open, High, Low, Close float64
	TickVolume             int64
	Spread                 int32 // Points.
	RealVolume             int64
	HasRealVolume          bool
}

// HistoryBars returns bars by opening time in [from, to], oldest first.
// The broker determines history coverage. The current bar may still be forming.
func (c *Client) HistoryBars(ctx context.Context, symbol string, timeframe Timeframe, from, to time.Time) ([]Bar, error) {
	payload, err := ratesPayload(symbol, timeframe, from, to)
	if err != nil {
		return nil, err
	}
	var body []byte
	err = c.withSession(ctx, func(ctx context.Context, s *accountSession) error {
		var err error
		body, err = s.request(ctx, cmdRates, payload)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("MT5 history bars %q: %w", symbol, err)
	}
	bars, err := parseRateBars(body)
	if err != nil {
		return nil, fmt.Errorf("MT5 history bars %q: %w", symbol, err)
	}
	compareTime := func(bar Bar, at time.Time) int { return bar.Time.Compare(at) }
	first, _ := slices.BinarySearchFunc(bars, from, compareTime)
	last, found := slices.BinarySearchFunc(bars, to, compareTime)
	if found {
		last++
	}
	return bars[first:last:last], nil
}

func ratesPayload(symbol string, timeframe Timeframe, from, to time.Time) ([]byte, error) {
	units := utf16.Encode([]rune(symbol))
	if strings.TrimSpace(symbol) == "" || !utf8.ValidString(symbol) || strings.ContainsRune(symbol, 0) || len(units) > 32 {
		return nil, fmt.Errorf("invalid history symbol %q", symbol)
	}
	switch timeframe {
	case TimeframeM1, TimeframeM5, TimeframeM15, TimeframeM30, TimeframeH1, TimeframeH4, TimeframeD1, TimeframeW1, TimeframeMN1:
	default:
		return nil, fmt.Errorf("unsupported history timeframe %d", timeframe)
	}
	start, end := from.Unix(), to.Unix()
	if from.After(to) || start < 0 || end > math.MaxInt32 {
		return nil, fmt.Errorf("invalid history range [%s, %s] for signed 32-bit Unix seconds", from, to)
	}
	payload := make([]byte, 74)
	for i, unit := range units {
		little.PutUint16(payload[2*i:], unit)
	}
	little.PutUint16(payload[64:], uint16(timeframe))
	little.PutUint32(payload[66:], uint32(start))
	little.PutUint32(payload[70:], uint32(end))
	return payload, nil
}

func parseRateBars(body []byte) ([]Bar, error) {
	if len(body) == 0 {
		return []Bar{}, nil
	}
	// Standard and extended record sizes have common multiples. Validate
	// the rows before selecting a layout so a length match alone cannot
	// make us return misaligned prices or timestamps.
	standard := decodeRateBars(body, 48)
	extended := decodeRateBars(body, 56)
	switch {
	case standard != nil && extended != nil:
		return nil, fmt.Errorf("ambiguous historical bar response (%d bytes)", len(body))
	case standard != nil:
		return standard, nil
	case extended != nil:
		return extended, nil
	default:
		return nil, fmt.Errorf("invalid historical bar response (%d bytes)", len(body))
	}
}

func decodeRateBars(body []byte, size int) []Bar {
	if len(body)%size != 0 {
		return nil
	}
	bars := make([]Bar, 0, len(body)/size)
	direction := 0
	for offset := 0; offset < len(body); offset += size {
		row := body[offset : offset+size]
		stamp := int64(int32(little.Uint32(row)))
		b := Bar{
			Time: time.Unix(stamp, 0).UTC(),
			Open: moneyAt(row, 4), High: moneyAt(row, 12), Low: moneyAt(row, 20), Close: moneyAt(row, 28),
			TickVolume: int64(little.Uint64(row[36:])), Spread: int32(little.Uint32(row[44:])),
			HasRealVolume: size == 56,
		}
		if b.HasRealVolume {
			b.RealVolume = int64(little.Uint64(row[48:]))
		}
		if stamp < 0 || b.TickVolume < 0 || b.RealVolume < 0 || !validBarPrices(b) {
			return nil
		}
		if offset > 0 {
			step := b.Time.Compare(bars[len(bars)-1].Time)
			if step == 0 || (direction != 0 && direction != step) {
				return nil
			}
			direction = step
		}
		bars = append(bars, b)
	}
	if direction < 0 {
		slices.Reverse(bars)
	}
	return bars
}

func validBarPrices(b Bar) bool {
	for _, price := range [...]float64{b.Open, b.High, b.Low, b.Close} {
		if math.IsNaN(price) || math.IsInf(price, 0) {
			return false
		}
	}
	return b.Low <= min(b.Open, b.Close) && max(b.Open, b.Close) <= b.High
}

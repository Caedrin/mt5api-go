package mt5

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
)

type position = Position

type Position struct {
	marginRate, contractSize float64
	Ticket                   uint64      `json:"ticket,string"`
	Symbol                   string      `json:"symbol"`
	Side                     string      `json:"side"`
	Lots                     json.Number `json:"lots"`
	OpenPrice                float64     `json:"open_price"`
	SnapshotPrice            float64     `json:"snapshot_price"`
	SL                       float64     `json:"stop_loss"`
	TP                       float64     `json:"take_profit"`
	Profit                   float64     `json:"profit"`
	Swap                     float64     `json:"swap"`
	Commission               float64     `json:"commission"`
	OpenedMS                 int64       `json:"open_time_msc"`
	UpdatedMS                int64       `json:"update_time_msc"`
	Comment                  string      `json:"comment"`
}

func volumeLots(units uint64) json.Number {
	const unitsPerLot = 100_000_000
	lots := fmt.Sprintf("%d.%08d", units/unitsPerLot, units%unitsPerLot)
	return json.Number(strings.TrimSuffix(strings.TrimRight(lots, "0"), "."))
}

// parseExposure validates record boundaries before passing a 344-byte record.
func decodePosition(b []byte) (position, error) {
	pos := position{
		Ticket: little.Uint64(b), Symbol: accountText(b[24:88]),
		Side:       enumLabel(little.Uint32(b[88:]), "buy", "sell"),
		Lots:       volumeLots(little.Uint64(b[124:])),
		marginRate: moneyAt(b, 148), contractSize: moneyAt(b, 252),
		OpenPrice: moneyAt(b, 92), SnapshotPrice: moneyAt(b, 100),
		SL: moneyAt(b, 108), TP: moneyAt(b, 116), Profit: moneyAt(b, 132),
		Commission: moneyAt(b, 156), Swap: moneyAt(b, 164), Comment: accountText(b[188:252]),
		OpenedMS:  int64(little.Uint32(b[16:]))*1000 + int64(int32(little.Uint32(b[336:]))),
		UpdatedMS: int64(little.Uint32(b[20:]))*1000 + int64(int32(little.Uint32(b[340:]))),
	}
	for _, v := range []float64{pos.OpenPrice, pos.SnapshotPrice, pos.SL, pos.TP, pos.Profit, pos.Commission, pos.Swap} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return position{}, fmt.Errorf("持仓 %d 包含无效价格或金额", pos.Ticket)
		}
	}
	return pos, nil
}

func (s *accountSession) positions(ctx context.Context) (exposure, error) {
	view := s.positionView
	var revision uint64
	if view != nil {
		select {
		case view.readGate <- struct{}{}:
			defer func() { <-view.readGate }()
		case <-ctx.Done():
			return exposure{}, ctx.Err()
		}
		revision = view.revision()
	}
	body, err := s.snapshotRequest(ctx, cmdPositions)
	if err != nil {
		return exposure{}, fmt.Errorf("查询持仓和挂单失败: %w", err)
	}
	book, err := parseExposure(body)
	if err == nil && view != nil {
		view.merge(&book, revision)
	}
	return book, err
}

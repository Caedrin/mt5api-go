package mt5

import (
	"context"
	"errors"
	"fmt"
	"math"
)

func normalizeClosePrice(price float64) (float64, error) {
	if price < 0 || math.IsNaN(price) || math.IsInf(price, 0) {
		return 0, errors.New("closing request price must be finite and nonnegative")
	}
	if price == 0 {
		return 0, nil
	}
	// Match the DLL's Math.Round(price, 8) for caller-supplied prices.
	if price < 1e16 {
		price = math.RoundToEven(price*1e8) / 1e8
	}
	return price, nil
}

func (s *accountSession) openPosition(ctx context.Context, id uint64) (position, error) {
	book, err := s.positions(ctx)
	if err != nil {
		return position{}, err
	}
	for _, p := range book.Positions {
		if p.Ticket == id {
			return p, nil
		}
	}
	return position{}, fmt.Errorf("当前账户没有票号为 %d 的未平仓持仓", id)
}

func prepareClose(spec symbolSpec, p position, requested uint64) (marketOrder, error) {
	if p.Ticket == 0 || p.Symbol == "" || p.Symbol != spec.Symbol {
		return marketOrder{}, errors.New("平仓持仓票号或品种不匹配")
	}
	if requested == 0 { // The CLI only passes zero when -lots was omitted.
		var err error
		requested, err = lotUnits(p.Lots.String())
		if err != nil || requested == 0 {
			return marketOrder{}, fmt.Errorf("持仓 %d 的可平手数无效", p.Ticket)
		}
	}
	var side string
	switch p.Side {
	case "buy":
		side = "sell"
	case "sell":
		side = "buy"
	default:
		return marketOrder{}, fmt.Errorf("持仓 %d 的方向无效：%s", p.Ticket, p.Side)
	}
	return buildMarketOrder(spec, side, requested, p.Ticket)
}

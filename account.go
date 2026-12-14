package mt5

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"strconv"
	"time"
	"unicode/utf16"
)

const (
	cmdAccount   = 3
	cmdPositions = 4
)

type accountInfo = AccountInfo

type AccountInfo struct {
	serverOffsetSeconds                                 int64
	Name, Company, Server, Currency                     string
	Type                                                byte
	Build                                               uint16
	Digits, Leverage, Rights, MarginMode, ThresholdUnit uint32
	Balance, Credit, Commission, MarginCall, StopOut    float64
	ProfitMode, FreeMarginMode                          uint32
	BlockedProfit                                       float64
}

type exposure struct {
	Positions    []position
	Orders       uint32
	pending      []marginOrder
	Profit, Swap float64
}

func (s *accountSession) snapshotRequest(ctx context.Context, cmd uint16) ([]byte, error) {
	return s.request(ctx, cmd, nil)
}

func (s *accountSession) request(ctx context.Context, cmd uint16, payload []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if s.mux != nil {
		return s.mux.query(ctx, cmd, payload)
	}
	deadline, _ := ctx.Deadline()
	if err := setDeadlines(s.conn, deadline); err != nil {
		return nil, err
	}
	return exchangeWithPush(s.conn, s.key, cmd, payload, s.onPush)
}

func moneyAt(data []byte, offset int) float64 {
	return math.Float64frombits(little.Uint64(data[offset:]))
}

func accountText(data []byte) string {
	var units []uint16
	for i := 0; i+1 < len(data); i += 2 {
		unit := little.Uint16(data[i:])
		if unit == 0 {
			break
		}
		units = append(units, unit)
	}
	return string(utf16.Decode(units))
}

func parseAccount(data []byte) (accountInfo, error) {
	// Real41 WebTerminal account header. The doubles at offsets 752 and
	// 760 are risk thresholds; current account margin is computed separately.
	if len(data) < 816 {
		return accountInfo{}, fmt.Errorf("账户响应过短 (%d/816 字节)", len(data))
	}
	a := accountInfo{
		serverOffsetSeconds: int64(int32(little.Uint32(data[739:]))) + 3600*int64(int8(data[743])),
		Type:                data[0], Rights: little.Uint32(data[1:]),
		Balance: moneyAt(data, 9), Credit: moneyAt(data, 17),
		Currency: accountText(data[25:89]), Digits: little.Uint32(data[89:]),
		Leverage: little.Uint32(data[93:]), Name: accountText(data[97:353]),
		Build: little.Uint16(data[353:]), Server: accountText(data[355:483]),
		Company: accountText(data[483:739]), MarginMode: little.Uint32(data[744:]),
		MarginCall: moneyAt(data, 752), StopOut: moneyAt(data, 760), ThresholdUnit: little.Uint32(data[768:]),
		FreeMarginMode: little.Uint32(data[748:]), ProfitMode: little.Uint32(data[780:]), BlockedProfit: moneyAt(data, 784),
		Commission: moneyAt(data, 792) + moneyAt(data, 800),
	}
	for _, v := range []float64{a.Balance, a.Credit, a.MarginCall, a.StopOut, a.BlockedProfit, a.Commission} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return accountInfo{}, fmt.Errorf("账户响应包含无效金额")
		}
	}
	if a.Digits > 8 {
		return accountInfo{}, fmt.Errorf("账户货币精度异常 (%d)", a.Digits)
	}
	return a, nil
}

const positionSize, orderSize = 344, 356

func parseExposure(body []byte) (exposure, error) {
	if len(body) < 8 {
		return exposure{}, fmt.Errorf("持仓与挂单响应缺少记录数")
	}
	count := little.Uint32(body)
	orderOffset := 4 + uint64(count)*positionSize
	if orderOffset+4 > uint64(len(body)) {
		return exposure{}, fmt.Errorf("持仓记录不完整")
	}
	p := exposure{Orders: little.Uint32(body[orderOffset:])}
	recordsEnd := orderOffset + 4 + uint64(p.Orders)*orderSize
	if recordsEnd > uint64(len(body)) {
		return exposure{}, fmt.Errorf("cmd=4 挂单记录不完整：%d 笔挂单需要 %d 字节，实际剩余 %d 字节", p.Orders, uint64(p.Orders)*orderSize, uint64(len(body))-orderOffset-4)
	}
	// XM build 5660 may zero-fill the buffer after both counted arrays.
	if tail := body[recordsEnd:]; len(bytes.TrimRight(tail, "\x00")) != 0 {
		return exposure{}, fmt.Errorf("cmd=4 持仓和挂单记录之后有 %d 字节未识别数据", len(tail))
	}
	p.Positions = make([]position, 0, count)
	for off := 4; off < int(orderOffset); off += positionSize {
		pos, err := decodePosition(body[off : off+positionSize])
		if err != nil {
			return exposure{}, err
		}
		p.Positions = append(p.Positions, pos)
		p.Profit += pos.Profit
		p.Swap += pos.Swap
	}
	if math.IsNaN(p.Profit) || math.IsInf(p.Profit, 0) || math.IsNaN(p.Swap) || math.IsInf(p.Swap, 0) {
		return exposure{}, fmt.Errorf("持仓盈亏字段无效")
	}
	for off := orderOffset + 4; off < recordsEnd; off += orderSize {
		row := body[off : off+orderSize]
		kind := little.Uint32(row[148:])
		price := moneyAt(row, 164)
		if kind == 6 || kind == 7 {
			price = moneyAt(row, 172)
		}
		if kind < 2 && price == 0 {
			price = moneyAt(row, 180)
		}
		p.pending = append(p.pending, marginOrder{symbol: accountText(row[72:136]), kind: kind,
			units: little.Uint64(row[212:]), positionID: little.Uint64(row[232:]), price: price,
			contractSize: moneyAt(row, 304), rate: moneyAt(row, 336)})
	}
	return p, nil
}

func enumLabel(value uint32, labels ...string) string {
	if uint64(value) < uint64(len(labels)) {
		return labels[value]
	}
	return fmt.Sprintf("未知 (%d)", value)
}

func (a accountInfo) amount(value float64) string {
	return strconv.FormatFloat(value, 'f', int(a.Digits), 64) + " " + a.Currency
}

func (a accountInfo) printDetails(w io.Writer) {
	fmt.Fprintf(w, "账户名称  %s\n券商  %s\n服务器  %s (build %d)\n", a.Name, a.Company, a.Server, a.Build)
	fmt.Fprintf(w, "账户类型  %s\n保证金模式  %s\n账户杠杆  1:%d\n",
		enumLabel(uint32(a.Type), "真实", "模拟", "竞赛", "预备"), enumLabel(a.MarginMode, "零售净额", "交易所", "零售对冲"), a.Leverage)
	fmt.Fprintf(w, "投资者密码登录  %t\n只读标志  %t\n禁止交易标志  %t\n", a.Rights&8 != 0, a.Rights&512 != 0, a.Rights&4 != 0)
	fmt.Fprintf(w, "账户余额  %s\n信用额  %s\n累计佣金（带符号）  %s\n", a.amount(a.Balance), a.amount(a.Credit), a.amount(a.Commission))
	unit := enumLabel(a.ThresholdUnit, "%", a.Currency)
	fmt.Fprintf(w, "保证金预警阈值  %g %s\n强平阈值  %g %s\n", a.MarginCall, unit, a.StopOut, unit)
}

func (a accountInfo) printFunds(w io.Writer, p exposure, f funds, err error) {
	fmt.Fprintf(w, "持仓笔数  %d\n挂单笔数  %d\n持仓快照盈亏  %s\n隔夜利息  %s\n", len(p.Positions), p.Orders, a.amount(p.Profit), a.amount(p.Swap))
	for _, pos := range p.Positions {
		fmt.Fprintf(w, "#%d  %s  %s  %s 手  开仓价 %v  快照价 %v  盈亏 %s\n", pos.Ticket, pos.Symbol, pos.Side, pos.Lots, pos.OpenPrice, pos.SnapshotPrice, a.amount(pos.Profit))
	}
	if f.equityKnown {
		fmt.Fprintf(w, "净值（计算）  %s\n", a.amount(f.equity))
	}
	if err != nil {
		if !f.equityKnown {
			fmt.Fprint(w, "净值 / ")
		}
		fmt.Fprintf(w, "已用保证金 / 可用保证金 / 保证金水平  未计算（%v）\n", err)
		return
	}
	fmt.Fprintf(w, "已用保证金（计算）  %s\n可用保证金（计算）  %s\n", a.amount(f.used), a.amount(f.free))
	if f.used == 0 {
		fmt.Fprintln(w, "保证金水平  不适用（已用保证金为零）")
		return
	}
	fmt.Fprintf(w, "保证金水平（计算）  %.2f%%\n", f.level)
}

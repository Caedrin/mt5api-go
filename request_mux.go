package mt5

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// One reader owns the socket. Writers hold writeGate only through the frame
// write. Uncorrelated queries serialize per command; trades correlate by ID.
type requestMux struct {
	conn           *websocket.Conn
	block          cipher.Block
	writeGate      chan struct{}
	onPush         func(uint16, []byte)
	onOrderRequest func(OrderRequestTrace)
	done           chan struct{}

	mu      sync.Mutex
	err     error
	nextID  uint32
	orders  map[uint32]*pendingOrder
	queries map[uint16]*pendingQuery
	// cmd=12 has no request ID. Once acknowledgements overlap, none can be
	// attributed until the entire group drains, even if cmd=19 arrived first.
	ackCount uint64
	soleAck  uint32
}

type pendingOrder struct {
	sentAt     time.Time
	resultAt   time.Time
	acceptedMS *float64
	hookMS     float64
	done       chan struct{}
	report     OrderReport
	err        error
}

func (p *pendingOrder) recordResponse(received time.Time) {
	if p.report.ResponseMS == nil && !p.sentAt.IsZero() && !received.Before(p.sentAt) {
		ms := float64(received.Sub(p.sentAt)) / float64(time.Millisecond)
		p.report.ResponseMS = &ms
	}
}

func (p *pendingOrder) recordAcceptance(at time.Time) {
	if p.acceptedMS == nil && !p.sentAt.IsZero() && !at.Before(p.sentAt) {
		ms := float64(at.Sub(p.sentAt)) / float64(time.Millisecond)
		p.acceptedMS = &ms
	}
}

type pendingQuery struct {
	done    chan struct{}
	body    []byte
	err     error
	timer   *time.Timer
	expired bool
}

func newRequestMux(s *accountSession) (*requestMux, error) {
	block, err := aes.NewCipher(s.key)
	if err != nil {
		return nil, err
	}
	var seed [4]byte
	if _, err := rand.Read(seed[:]); err != nil {
		return nil, err
	}
	s.conn.SetReadLimit(64 << 20)
	return &requestMux{conn: s.conn, block: block, writeGate: make(chan struct{}, 1), done: make(chan struct{}), nextID: little.Uint32(seed[:]), orders: make(map[uint32]*pendingOrder), queries: make(map[uint16]*pendingQuery)}, nil
}

func (m *requestMux) closed() bool {
	select {
	case <-m.done:
		return true
	default:
		return false
	}
}

func (m *requestMux) stop(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stopLocked(err)
}
func (m *requestMux) stopLocked(err error) {
	if m.err != nil {
		return
	}
	m.err = err
	m.conn.Close()
	close(m.done)
	for id, p := range m.orders {
		m.finishOrder(id, p, err)
	}
	for cmd, p := range m.queries {
		m.finishQuery(cmd, p, nil, err)
	}
}
func (m *requestMux) finishOrder(id uint32, p *pendingOrder, err error) {
	delete(m.orders, id)
	p.err = err
	close(p.done)
	if m.err == nil && len(m.orders) == 0 {
		for cmd, q := range m.queries {
			if q.expired {
				m.stopLocked(fmt.Errorf("cmd=%d: %w", cmd, context.DeadlineExceeded))
				break
			}
		}
	}
}
func (m *requestMux) finishQuery(cmd uint16, p *pendingQuery, body []byte, err error) {
	delete(m.queries, cmd)
	p.body, p.err = body, err
	p.timer.Stop()
	close(p.done)
}

func (m *requestMux) read() {
	for {
		if err := m.conn.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
			m.stop(err)
			return
		}
		kind, packet, err := m.conn.ReadMessage()
		received := time.Now()
		if err != nil {
			m.stop(err)
			return
		}
		frame, err := decodeReply(m.block, kind, packet)
		if err != nil {
			m.stop(err)
			return
		}
		cmd := little.Uint16(frame[2:])
		switch cmd {
		case cmdTradePush, cmdAccountUpdate, cmdSymbolUpdate, cmdMarginSpreads:
			if m.onPush != nil && frame[4] == 0 {
				m.onPush(cmd, frame[5:])
			}
			continue
		}
		m.dispatch(cmd, frame[4], frame[5:], received)
	}
}

func (m *requestMux) dispatch(cmd uint16, code byte, body []byte, received time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch cmd {
	case cmdTradeResult:
		if len(body) < 8 {
			return
		} // No attributable request ID.
		id := little.Uint32(body[4:])
		if p := m.orders[id]; p != nil {
			done, err := p.report.applyResult(code, body)
			if err == nil {
				p.recordResponse(received)
				if done {
					p.resultAt = received
				} else if little.Uint32(body[4+tradeRequestSize:]) == retcodeRequestAccepted {
					p.recordAcceptance(received)
				}
			}
			if done {
				m.finishOrder(id, p, err)
			}
		}
	case cmdTradeRequest:
		if m.ackCount == 0 {
			return
		}
		id := m.soleAck
		m.ackCount--
		m.soleAck = 0
		p := m.orders[id]
		if p == nil {
			return
		} // Ambiguous or already completed. Await correlated reports.
		if code != 0 {
			p.recordResponse(received)
			p.resultAt = received
			p.report.Status = "rejected"
			m.finishOrder(id, p, fmt.Errorf("cmd=12 返回错误码 %d", code))
			return
		}
		if len(body) != 4 {
			m.finishOrder(id, p, errors.New("cmd=12 回包长度异常"))
			return
		}
		rc := little.Uint32(body)
		p.recordResponse(received)
		switch status := orderStatus(rc); status {
		case "processing", "filled", "placed", "partially_filled": // cmd=19 carries execution details.
			if rc == retcodeRequestAccepted {
				p.recordAcceptance(received)
			}
		default:
			p.resultAt = received
			p.report.Status, p.report.Retcode = status, rc
			m.finishOrder(id, p, nil)
		}
	case cmdHeartbeat:
		if code != 0 {
			m.stopLocked(fmt.Errorf("heartbeat rejected: %d", code))
		}
	default:
		if p := m.queries[cmd]; p != nil {
			var err error
			if code != 0 {
				err = fmt.Errorf("命令 %d 被服务器拒绝，返回码 %d", cmd, code)
			}
			m.finishQuery(cmd, p, body, err)
		}
	}
}

func (m *requestMux) lockWriter(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.done:
		return ErrClosed
	case m.writeGate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-m.writeGate
			return err
		}
		return nil
	}
}

// Caller owns writeGate. A write error may occur after bytes left the client.
func (m *requestMux) write(ctx context.Context, cmd uint16, body []byte, order *pendingOrder) (written time.Time) {
	deadline := time.Now().Add(5 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := m.conn.SetWriteDeadline(deadline); err != nil {
		m.stop(err)
		return
	}
	frame, err := commandFrame(m.block, cmd, body)
	if err != nil {
		m.stop(err)
		return
	}
	if order != nil {
		if m.onOrderRequest != nil {
			started := time.Now()
			m.onOrderRequest(order.report.marketOrder.trace(order.report.RequestID))
			order.hookMS = milliseconds(time.Since(started))
		}
		m.mu.Lock()
		order.sentAt = time.Now()
		m.mu.Unlock()
	}
	if err := m.conn.WriteMessage(websocket.BinaryMessage, frame); err != nil {
		m.stop(err)
		return
	}
	if order != nil {
		return time.Now()
	}
	return
}

func (m *requestMux) heartbeat(ctx context.Context) {
	select {
	case m.writeGate <- struct{}{}:
	default:
		return
	}
	defer func() { <-m.writeGate }()
	if !m.closed() && ctx.Err() == nil {
		m.write(ctx, cmdHeartbeat, nil, nil)
	}
}

func (m *requestMux) query(ctx context.Context, cmd uint16, body []byte) ([]byte, error) {
	for {
		if err := m.lockWriter(ctx); err != nil {
			return nil, err
		}
		m.mu.Lock()
		if m.err != nil {
			err := m.err
			m.mu.Unlock()
			<-m.writeGate
			return nil, err
		}
		if prev := m.queries[cmd]; prev != nil {
			m.mu.Unlock()
			<-m.writeGate
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-prev.done:
			}
			continue
		}
		p := &pendingQuery{done: make(chan struct{})}
		m.queries[cmd] = p
		// After cancellation a late untagged reply still belongs to this query.
		// If it never arrives, retire the socket instead of reusing that command.
		p.timer = time.AfterFunc(15*time.Second, func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.queries[cmd] == p {
				p.expired = true
				if len(m.orders) != 0 {
					return
				} // Never interrupt pending trades to recycle a query.
				m.stopLocked(fmt.Errorf("cmd=%d: %w", cmd, context.DeadlineExceeded))
			}
		})
		m.mu.Unlock()
		m.write(ctx, cmd, body, nil)
		<-m.writeGate
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-p.done:
			return p.body, p.err
		}
	}
}

func milliseconds(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

func (m *requestMux) trade(ctx context.Context, order marketOrder, prepare func(*marketOrder) error) (report OrderReport, err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	started := time.Now()
	err = m.lockWriter(ctx)
	timing := &OrderWireTiming{WriterWaitMS: milliseconds(time.Since(started))}
	defer func() { report.WireTiming = timing }()
	if err != nil {
		return OrderReport{}, err
	}
	if prepare != nil {
		if err := prepare(&order); err != nil {
			<-m.writeGate
			return OrderReport{}, err
		}
	}
	m.mu.Lock()
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		<-m.writeGate
		return OrderReport{}, err
	}
	if m.err != nil {
		err := m.err
		m.mu.Unlock()
		<-m.writeGate
		return OrderReport{}, err
	}
	for {
		m.nextID++
		if m.nextID != 0 && m.orders[m.nextID] == nil {
			break
		}
	}
	id := m.nextID
	p := &pendingOrder{done: make(chan struct{}), report: OrderReport{marketOrder: order, RequestID: id, Status: "unknown"}}
	m.orders[id] = p
	m.ackCount++
	if m.ackCount == 1 {
		m.soleAck = id
	} else {
		m.soleAck = 0
	}
	m.mu.Unlock()
	written := m.write(ctx, cmdTradeRequest, order.payload(id), p)
	<-m.writeGate
	select {
	case <-p.done:
	case <-ctx.Done():
		m.mu.Lock()
		if m.orders[id] == p {
			m.finishOrder(id, p, ctx.Err())
		}
		m.mu.Unlock()
	}
	timing.SentAt, timing.AcceptedMS = p.sentAt.UTC(), p.acceptedMS
	timing.RequestHookMS = p.hookMS
	timing.Written, timing.Confirmed = !written.IsZero(), !p.resultAt.IsZero()
	if timing.Written {
		timing.SubmitMS = milliseconds(written.Sub(p.sentAt))
	}
	if timing.Written && timing.Confirmed {
		timing.ConfirmMS = milliseconds(max(0, p.resultAt.Sub(written)))
	}
	return p.report, p.err
}

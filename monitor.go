package mt5

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/gorilla/websocket"
)

type sessionConnector func(context.Context) (*accountSession, error)

var errStreamOutput = errors.New("输出监听 JSON 失败")

func writeStreamJSON(enc *json.Encoder, value any) error {
	if err := enc.Encode(value); err != nil {
		return fmt.Errorf("%w: %w", errStreamOutput, err)
	}
	return nil
}

func retryStreamConnection(err error) bool {
	if err == nil || errors.Is(err, errStreamOutput) || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, errNoReachableNode) {
		return true
	}
	var status *terminalHTTPStatus
	if errors.As(err, &status) && (status.code == 408 || status.code == 429 || status.code >= 500 && status.code <= 599) {
		return true
	}
	var closeErr *websocket.CloseError
	if errors.As(err, &closeErr) {
		return websocket.IsCloseError(closeErr,
			websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.CloseNoStatusReceived,
			websocket.CloseAbnormalClosure, websocket.CloseInternalServerErr,
			websocket.CloseServiceRestart, websocket.CloseTryAgainLater)
	}
	var op *net.OpError
	var dns *net.DNSError
	var timeout net.Error
	return errors.As(err, &op) || errors.As(err, &dns) || (errors.As(err, &timeout) && timeout.Timeout()) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, websocket.ErrCloseSent)
}

func monitorStream(ctx context.Context, connect sessionConnector, log io.Writer, name string, listen func(*accountSession) error) error {
	const maxDelay = 30 * time.Second
	delay := time.Second
	reconnecting := false
	var previous *accountSession
	for ctx.Err() == nil {
		session, err := connect(context.WithValue(ctx, previousSessionKey{}, previous))
		if err == nil {
			previous = session
			start := time.Now()
			if reconnecting {
				fmt.Fprintf(log, "已重新登录，正在恢复%s监听。\n", name)
			} else {
				fmt.Fprintf(log, "已登录，正在启动%s监听。按 Ctrl+C 停止。\n", name)
			}
			err = listen(session)
			session.conn.Close()
			if time.Since(start) >= maxDelay {
				delay = time.Second
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !retryStreamConnection(err) {
			return err
		}
		fmt.Fprintf(log, "%s连接中断，%s 后重试（%v）\n", name, delay, err)
		reconnecting = true
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(2*delay, maxDelay)
	}
	return ctx.Err()
}

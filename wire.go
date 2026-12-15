package realtime

import (
	"context"
	"errors"
	"io"
	"net"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
	"github.com/quic-go/quic-go"
)

type wsWire[T Payload] struct {
	*websocket.Conn
	controlTimeout time.Duration
}

// A control frame can be sent concurrently with reads and writes. Bound this
// best-effort notice and keep callback errors out of the close reason.
func (w wsWire[T]) sendClose(code int) {
	_ = w.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(w.controlTimeout))
}

func (w wsWire[T]) messageType() int {
	var zero T
	if _, ok := any(zero).([]byte); ok {
		return websocket.BinaryMessage
	}
	return websocket.TextMessage
}

func (w wsWire[T]) close() { _ = w.Close() }
func (w wsWire[T]) read() (T, error) {
	var zero T
	kind, data, err := w.ReadMessage()
	if err != nil {
		return zero, err
	}
	if kind != w.messageType() {
		if w.messageType() == websocket.BinaryMessage {
			w.sendClose(websocket.CloseUnsupportedData)
		}
		return zero, ErrInvalidMessage
	}
	if kind == websocket.TextMessage && !utf8.Valid(data) {
		return zero, ErrInvalidMessage
	}
	return T(data), nil
}
func (w wsWire[T]) write(msg T) error { return w.WriteMessage(w.messageType(), []byte(msg)) }

// Gorilla processes close and ping frames only while reading. Use one reader
// during callbacks, with at most one complete message waiting for dispatch.
func (w wsWire[T]) watch(ctx context.Context, cancel context.CancelFunc) (func() (T, error), <-chan struct{}) {
	messages := make(chan T)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		for {
			msg, err := w.read()
			if err != nil {
				return
			}
			select {
			case messages <- msg:
			case <-ctx.Done():
				return
			}
		}
	}()
	return func() (T, error) {
		var zero T
		select {
		case msg := <-messages:
			return msg, nil
		case <-ctx.Done():
			return zero, ctx.Err()
		}
	}, done
}

type quicWire[T Payload] struct {
	*quic.Stream
	conn         *quic.Conn
	codec        Codec[T]
	frameTimeout time.Duration
}

func (q quicWire[T]) close() { _ = q.conn.CloseWithError(0, "") }

var errFrameTimeout = errors.New("realtime: message read timed out")

func (q quicWire[T]) read() (msg T, err error) {
	var zero T
	// Start the absolute read deadline with the first byte. A quiet stream
	// does not need a periodic application timer.
	var first [1]byte
	if _, err = q.Peek(first[:]); err != nil {
		return zero, err
	}
	if err = q.SetReadDeadline(time.Now().Add(q.frameTimeout)); err != nil {
		return zero, err
	}
	defer codecGuard(&err)
	msg, err = q.codec.ReadMessage(q.Stream)
	if err != nil {
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			return zero, errFrameTimeout
		}
		if err == io.EOF {
			return zero, io.ErrUnexpectedEOF
		}
		return zero, err
	}
	if !valid(msg) {
		return zero, ErrInvalidMessage
	}
	return msg, q.SetReadDeadline(time.Time{})
}

func (q quicWire[T]) write(msg T) (err error) {
	defer codecGuard(&err)
	return q.codec.WriteMessage(q.Stream, msg)
}

func codecGuard(err *error) {
	if recover() != nil {
		*err = ErrInvalidMessage
	}
}

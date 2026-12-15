package realtime

import (
	"context"
	"io"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
	"github.com/quic-go/quic-go"
)

func (c *connection[T]) invalidMessage() {
	var zero T
	if _, binary := any(zero).([]byte); !binary {
		return
	}
	c.rejectMessage(QUICInvalidMessageCode)
}

func (c *connection[T]) rejectMessage(code int) {
	switch w := c.channel.(type) {
	case wsWire[T]:
		w.sendClose(code)
	case quicWire[T]:
		c.closeWith(func() { _ = w.conn.CloseWithError(quic.ApplicationErrorCode(code), "") })
	}
}

type wsWire[T Payload] struct {
	*websocket.Conn
	controlTimeout time.Duration
	input          *wsInput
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
func (w wsWire[T]) read() (msg T, err error) {
	var zero T
	w.input.between = *w.input.reads
	w.input.inMessage = false
	if err := w.input.awaitHeader(); err != nil {
		return zero, err
	}
	defer w.input.reads.finish(&err)
	kind, reader, err := w.NextReader()
	if err != nil {
		return zero, err
	}
	w.input.inMessage = true
	data, err := io.ReadAll(reader)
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
	conn  *quic.Conn
	codec Codec[T]
	reads *readLimits
}

func (q quicWire[T]) close() { _ = q.conn.CloseWithError(0, "") }

func (q quicWire[T]) read() (msg T, err error) {
	var zero T
	if err := q.SetReadDeadline(q.reads.deadline); err != nil {
		return zero, err
	}
	defer q.reads.finish(&err)
	var first [1]byte
	if _, err = q.Peek(first[:]); err != nil {
		return zero, err
	}
	if err = q.SetReadDeadline(q.reads.beginFrame()); err != nil {
		return zero, err
	}
	defer codecGuard(&err)
	msg, err = q.codec.ReadMessage(q.Stream)
	if err != nil {
		if err == io.EOF {
			return zero, io.ErrUnexpectedEOF
		}
		return zero, err
	}
	if !valid(msg) {
		return zero, ErrInvalidMessage
	}
	return msg, nil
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

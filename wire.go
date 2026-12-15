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

type wsWire struct{ *websocket.Conn }

func (w wsWire) close() { _ = w.Close() }
func (w wsWire) read() (string, error) {
	kind, data, err := w.ReadMessage()
	if err != nil {
		return "", err
	}
	if kind != websocket.TextMessage || !utf8.Valid(data) {
		return "", ErrInvalidMessage
	}
	return string(data), nil
}
func (w wsWire) write(text string) error { return w.WriteMessage(websocket.TextMessage, []byte(text)) }

// Gorilla processes close and ping frames only while reading. Use one reader
// during callbacks, with at most one complete message waiting for dispatch.
func (w wsWire) watch(ctx context.Context, cancel context.CancelFunc) (func() (string, error), <-chan struct{}) {
	messages := make(chan string)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		for {
			text, err := w.read()
			if err != nil {
				return
			}
			select {
			case messages <- text:
			case <-ctx.Done():
				return
			}
		}
	}()
	return func() (string, error) {
		select {
		case text := <-messages:
			return text, nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}, done
}

type quicWire struct {
	*quic.Stream
	conn         *quic.Conn
	codec        StreamCodec
	frameTimeout time.Duration
}

func (q quicWire) close() { _ = q.conn.CloseWithError(0, "") }

var errFrameTimeout = errors.New("realtime: message read timed out")

func (q quicWire) read() (text string, err error) {
	// Start the absolute read deadline with the first byte. A quiet stream
	// does not need a periodic application timer.
	var first [1]byte
	if _, err = q.Peek(first[:]); err != nil {
		return "", err
	}
	if err = q.SetReadDeadline(time.Now().Add(q.frameTimeout)); err != nil {
		return "", err
	}
	defer codecGuard(&err)
	text, err = q.codec.ReadMessage(q.Stream)
	if err != nil {
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			return "", errFrameTimeout
		}
		if err == io.EOF {
			return "", io.ErrUnexpectedEOF
		}
		return "", err
	}
	if !valid(text) {
		return "", ErrInvalidMessage
	}
	return text, q.SetReadDeadline(time.Time{})
}

func (q quicWire) write(text string) (err error) {
	defer codecGuard(&err)
	return q.codec.WriteMessage(q.Stream, text)
}

func codecGuard(err *error) {
	if recover() != nil {
		*err = ErrInvalidMessage
	}
}

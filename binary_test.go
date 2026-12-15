package realtime_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/8kgame/realtime-go"
	"github.com/gorilla/websocket"
	"github.com/quic-go/quic-go"
)

func TestBinaryVarintCodec(t *testing.T) {
	codec := realtime.BinaryVarintCodec{}
	var b bytes.Buffer
	// Compare against independently encoded length boundaries.
	for _, size := range []int{0, 1, 127, 128, 16383, 16384, realtime.MaxMessageBytes} {
		want := bytes.Repeat([]byte{0xff}, size)
		if err := codec.WriteMessage(&b, want); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(b.Bytes(), append(binary.AppendUvarint(nil, uint64(size)), want...)) {
			t.Fatalf("wrong framing for %d bytes", size)
		}
		got, err := codec.ReadMessage(&b)
		if err != nil || !bytes.Equal(got, want) || b.Len() != 0 {
			t.Fatalf("read %d bytes, want %d: %v", len(got), size, err)
		}
	}
	if err := codec.WriteMessage(&b, make([]byte, realtime.MaxMessageBytes+1)); !errors.Is(err, realtime.ErrInvalidMessage) || b.Len() != 0 {
		t.Fatal("invalid send was not rejected before writing")
	}
	for _, tc := range []struct {
		data []byte
		want error
	}{
		{nil, io.EOF},
		{[]byte{0x80}, io.ErrUnexpectedEOF},
		{[]byte{1}, io.ErrUnexpectedEOF},
		{[]byte{2, 1}, io.ErrUnexpectedEOF},
		{[]byte{0x80, 0}, realtime.ErrInvalidMessage},
		{[]byte{0xff, 0xff, 0x80}, realtime.ErrInvalidMessage},
		{binary.AppendUvarint(nil, realtime.MaxMessageBytes+1), realtime.ErrInvalidMessage},
	} {
		if _, err := codec.ReadMessage(bytes.NewReader(tc.data)); !errors.Is(err, tc.want) {
			t.Fatalf("%x: got %v, want %v", tc.data, err, tc.want)
		}
	}
}

func dialWS(t *testing.T, s *realtime.Server, roots *x509.CertPool) *websocket.Conn {
	t.Helper()
	d := websocket.Dialer{TLSClientConfig: &tls.Config{RootCAs: roots}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, _, err := d.DialContext(ctx, "wss://"+s.Addr()+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	deadline, _ := ctx.Deadline()
	if err := c.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := c.SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	return c
}

func binaryEcho(o *realtime.BinaryOptions) {
	o.OnMessage = func(ctx context.Context, c realtime.BinaryConnection, msg []byte) error {
		return c.Send(ctx, msg)
	}
}

func TestBinaryTransports(t *testing.T) {
	cfg, roots := loopbackConfig()
	s, err := realtime.ListenBinary(cfg, binaryEcho)
	if err != nil {
		t.Fatal(err)
	}
	serve(t, s)
	_, stream := openStream(t, s.Addr(), roots, realtime.DefaultBinaryProtocol)
	codec := realtime.BinaryVarintCodec{}
	ws := dialWS(t, s, roots)
	for _, body := range [][]byte{nil, {0xff, 0, 0xfe}, bytes.Repeat([]byte{0x80}, realtime.MaxMessageBytes), {0}} {
		if err := codec.WriteMessage(stream, body); err != nil {
			t.Fatal(err)
		}
		if err := ws.WriteMessage(websocket.BinaryMessage, body); err != nil {
			t.Fatal(err)
		}
		got, err := codec.ReadMessage(stream)
		if err != nil || !bytes.Equal(got, body) {
			t.Fatalf("QUIC: received %d bytes, want %d: %v", len(got), len(body), err)
		}
		kind, got, err := ws.ReadMessage()
		if err != nil || kind != websocket.BinaryMessage || !bytes.Equal(got, body) {
			t.Fatalf("WSS: received %d bytes of type %d, want %d binary bytes: %v", len(got), kind, len(body), err)
		}
	}
}

func requireWSClose(t *testing.T, c *websocket.Conn) error {
	t.Helper()
	_, _, err := c.ReadMessage()
	var timeout net.Error
	if err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
		t.Fatalf("expected immediate close, got %v", err)
	}
	return err
}

func requireCloseCode(t *testing.T, err error, code int) {
	t.Helper()
	var reason *websocket.CloseError
	if !errors.As(err, &reason) || reason.Code != code || reason.Text != "" {
		t.Fatalf("expected close %d without details, got %v", code, err)
	}
}

func TestRejectWrongMessageType(t *testing.T) {
	cfg, roots := loopbackConfig()
	s, err := realtime.ListenBinary(cfg, binaryEcho)
	if err != nil {
		t.Fatal(err)
	}
	serve(t, s)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, err := dialLoopback(t, ctx, s.Addr(), &tls.Config{RootCAs: roots, NextProtos: []string{realtime.DefaultProtocol}})
	if err == nil {
		_ = c.CloseWithError(0, "")
		t.Fatal("binary server negotiated text protocol")
	}
	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}
	text := startServer(t, cfg, echoTransport)
	for server, kind := range map[*realtime.Server]int{s: websocket.TextMessage, text: websocket.BinaryMessage} {
		ws := dialWS(t, server, roots)
		if err := ws.WriteMessage(kind, []byte("hello")); err != nil {
			t.Fatal(err)
		}
		err := requireWSClose(t, ws)
		if server == s {
			requireCloseCode(t, err, websocket.CloseUnsupportedData)
		}
		if server.Stats().MessagesReceived != 0 {
			t.Fatal("wrong message type dispatched")
		}
	}
}

func TestBinaryWSSCallbackClose(t *testing.T) {
	cfg, roots := loopbackConfig()
	cfg.Transports = realtime.WSS
	s, err := realtime.ListenBinary(cfg, func(o *realtime.BinaryOptions) {
		o.OnMessage = func(_ context.Context, _ realtime.BinaryConnection, b []byte) error {
			if len(b) == 0 {
				return errors.Join(errors.New("example detail"), realtime.ErrInvalidMessage)
			}
			return errors.New("other failure")
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	serve(t, s)
	for _, input := range [][]byte{nil, {0xff}} {
		ws := dialWS(t, s, roots)
		if err := ws.WriteMessage(websocket.BinaryMessage, input); err != nil {
			t.Fatal(err)
		}
		err := requireWSClose(t, ws)
		if len(input) == 0 {
			requireCloseCode(t, err, websocket.CloseInvalidFramePayloadData)
		} else if websocket.IsCloseError(err, websocket.CloseInvalidFramePayloadData, websocket.CloseUnsupportedData) {
			t.Fatal("unrelated failure classified as a format error")
		}
	}
}

func TestBinaryConfiguration(t *testing.T) {
	cfg, _ := loopbackConfig()
	cfg.QUICProtocol = realtime.DefaultBinaryProtocol
	expectListenFailure(t, cfg, "text listener accepted binary protocol")
	for _, tc := range []struct {
		protocol string
		codec    realtime.BinaryStreamCodec
		opt      func(*realtime.BinaryOptions)
	}{
		{"", singleByteCodec{}, binaryEcho},
		{realtime.DefaultBinaryProtocol, singleByteCodec{}, binaryEcho},
		{realtime.DefaultProtocol, singleByteCodec{}, binaryEcho},
		{"example/1", nil, binaryEcho},
		{"example/1", singleByteCodec{}, func(o *realtime.BinaryOptions) { binaryEcho(o); o.RequireProcessor = true }},
		{"example/1", singleByteCodec{}, nil},
	} {
		cfg.QUICProtocol = tc.protocol
		s, err := realtime.ListenBinaryWithCodec(cfg, tc.codec, tc.opt)
		if err == nil {
			_ = s.Close()
			t.Fatal("invalid binary configuration accepted")
		}
	}
	cfg.Codec = realtime.VarintCodec{}
	if s, err := realtime.ListenBinary(cfg, binaryEcho); err == nil {
		_ = s.Close()
		t.Fatal("binary listener accepted text codec")
	}
}

// A fixed-width test codec makes accidental use of the default framing visible.
type singleByteCodec struct{}

func (singleByteCodec) ReadMessage(r io.Reader) ([]byte, error) {
	buf := make([]byte, 1)
	_, err := io.ReadFull(r, buf)
	return buf, err
}

func (singleByteCodec) WriteMessage(w io.Writer, msg []byte) error {
	_, err := w.Write(msg)
	return err
}

func TestCustomBinaryCodec(t *testing.T) {
	cfg, roots := loopbackConfig()
	cfg.QUICProtocol = "example/1"
	s, err := realtime.ListenBinaryWithCodec(cfg, singleByteCodec{}, binaryEcho)
	if err != nil {
		t.Fatal(err)
	}
	serve(t, s)
	_, stream := openStream(t, s.Addr(), roots, cfg.QUICProtocol)
	want := []byte{0xff, 0xfe}
	if _, err := stream.Write(want); err != nil {
		t.Fatal(err)
	}
	var got [2]byte
	if _, err := io.ReadFull(stream, got[:]); err != nil || !bytes.Equal(got[:], want) {
		t.Fatalf("unexpected custom reply %x, %v", got, err)
	}
}

func TestBinaryProcessors(t *testing.T) {
	cfg, roots := loopbackConfig()
	var closed atomic.Int32
	s, err := realtime.ListenBinary(cfg, binaryEcho, func(o *realtime.BinaryOptions) {
		o.RequireProcessor = true
		o.NewProcessor = func(context.Context, realtime.ConnectionInfo) (realtime.BinaryMessageProcessor, error) {
			return realtime.BinaryMessageProcessor{
				Inbound: func(_ context.Context, b []byte) ([]byte, error) {
					if len(b) == 0 {
						return b, errors.New("empty")
					}
					return append([]byte{0xff}, b...), nil
				},
				Outbound: func(_ context.Context, b []byte) ([]byte, error) {
					return append([]byte{0xfe}, b...), nil
				},
				Close: func() { closed.Add(1) },
			}, nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	serve(t, s)
	_, stream := openStream(t, s.Addr(), roots, realtime.DefaultBinaryProtocol)
	codec := realtime.BinaryVarintCodec{}
	if err := codec.WriteMessage(stream, []byte{0}); err != nil {
		t.Fatal(err)
	}
	if got, err := codec.ReadMessage(stream); err != nil || !bytes.Equal(got, []byte{0xfe, 0xff, 0}) {
		t.Fatalf("unexpected QUIC result %x, %v", got, err)
	}
	// Inbound rejection and outbound expansion past the limit must both
	// terminate the connection without sending the input.
	for _, data := range [][]byte{nil, make([]byte, realtime.MaxMessageBytes-1)} {
		ws := dialWS(t, s, roots)
		if err := ws.WriteMessage(websocket.BinaryMessage, data); err != nil {
			t.Fatal(err)
		}
		requireWSClose(t, ws)
	}
	waitFor(t, func() bool { return closed.Load() == 2 })
	if stats := s.Stats(); stats.MessagesReceived != 2 || stats.MessagesSent != 1 || stats.ProcessingFailures != 2 {
		t.Fatalf("unexpected processor stats %+v", stats)
	}
}

func requireQUICClose(t *testing.T, c *quic.Conn, code quic.ApplicationErrorCode) {
	t.Helper()
	select {
	case <-c.Context().Done():
	case <-time.After(3 * time.Second):
		t.Fatal("missing QUIC application close")
	}
	err := context.Cause(c.Context())
	var app *quic.ApplicationError
	if !errors.As(err, &app) || !app.Remote || app.ErrorCode != code || app.ErrorMessage != "" {
		t.Fatalf("expected remote close %d without details, got %v", code, err)
	}
}

func TestBinaryQUICInvalidMessage(t *testing.T) {
	cfg, roots := loopbackConfig()
	cfg.Transports = realtime.QUIC
	s, err := realtime.ListenBinary(cfg, func(o *realtime.BinaryOptions) {
		o.FrameReadTimeout = 200 * time.Millisecond
		o.OnMessage = func(_ context.Context, _ realtime.BinaryConnection, b []byte) error {
			switch len(b) {
			case 0:
				return realtime.ErrInvalidMessage
			case 1:
				return errors.Join(errors.New("example detail"), realtime.ErrInvalidMessage)
			default:
				return errors.New("other failure")
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	serve(t, s)
	for _, tc := range []struct {
		name      string
		data      []byte
		fin       bool
		code      quic.ApplicationErrorCode
		delivered uint64
	}{
		{"direct", []byte{0}, false, 1007, 1},
		{"wrapped", []byte{1, 2}, false, 1007, 1},
		{"unrelated", []byte{2, 1, 2}, false, 0, 1},
		{"nonminimal", []byte{0x80, 0}, false, 1007, 0},
		{"oversized", binary.AppendUvarint(nil, realtime.MaxMessageBytes+1), false, 1007, 0},
		{"truncated length", []byte{0x80}, true, 1007, 0},
		{"truncated body", []byte{2, 1}, true, 1007, 0},
		{"read timeout", []byte{2, 1}, false, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, stream := openStream(t, s.Addr(), roots, realtime.DefaultBinaryProtocol)
			before := s.Stats().MessagesReceived
			if _, err := stream.Write(tc.data); err != nil {
				t.Fatal(err)
			}
			if tc.fin {
				if err := stream.Close(); err != nil {
					t.Fatal(err)
				}
			}
			requireQUICClose(t, c, tc.code)
			if got := s.Stats().MessagesReceived - before; got != tc.delivered {
				t.Fatalf("dispatched %d messages, want %d", got, tc.delivered)
			}
		})
	}
}

func TestTextQUICKeepsDefaultCloseCode(t *testing.T) {
	cfg, roots := loopbackConfig()
	cfg.Transports = realtime.QUIC
	s := startServer(t, cfg, func(o *realtime.Options) {
		o.OnMessage = func(context.Context, realtime.Connection, string) error {
			return realtime.ErrInvalidMessage
		}
	})
	for _, input := range [][]byte{{0}, {1, 0xff}} {
		c, stream := openStream(t, s.Addr(), roots, realtime.DefaultProtocol)
		if _, err := stream.Write(input); err != nil {
			t.Fatal(err)
		}
		requireQUICClose(t, c, 0)
	}
}

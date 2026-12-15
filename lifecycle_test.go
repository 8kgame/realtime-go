package realtime_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/8kgame/realtime-go"
	"github.com/gorilla/websocket"
	"github.com/quic-go/quic-go"
)

func startServer(t *testing.T, cfg realtime.Config, opt func(*realtime.Options)) *realtime.Server {
	t.Helper()
	server, err := realtime.Listen(cfg, opt)
	if err != nil {
		t.Fatal(err)
	}
	return serve(t, server)
}

func serve(t *testing.T, server *realtime.Server) *realtime.Server {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- server.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("shutdown timed out")
		}
	})
	return server
}

// Bind test clients to loopback explicitly, keeping simultaneous dials on
// the same interface as the test server even on hosts with several routes.
func dialLoopback(t *testing.T, ctx context.Context, addr string, tc *tls.Config) (*quic.Conn, error) {
	t.Helper()
	dst, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil || !dst.IP.IsLoopback() {
		t.Fatalf("expected a loopback address: %v", err)
	}
	sock, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sock.Close() })
	return quic.Dial(ctx, sock, dst, tc, nil)
}

func openStream(t *testing.T, addr string, roots *x509.CertPool, protocol string) (*quic.Conn, *quic.Stream) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := dialLoopback(t, ctx, addr, &tls.Config{RootCAs: roots, NextProtos: []string{protocol}})
	if err != nil {
		t.Fatalf("QUIC handshake: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseWithError(0, "") })
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("stream open: %v", err)
	}
	deadline, _ := ctx.Deadline()
	if err := stream.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	return conn, stream
}

func TestIdleAndIncompleteStreams(t *testing.T) {
	cfg, roots := loopbackConfig()
	cfg.Transports = realtime.QUIC
	server := startServer(t, cfg, func(o *realtime.Options) {
		o.StreamOpenTimeout = 250 * time.Millisecond
		o.FrameReadTimeout = 150 * time.Millisecond
		echoTransport(o)
	})
	_, healthy := openStream(t, server.Addr(), roots, realtime.DefaultProtocol)
	codec := realtime.VarintCodec{}
	check := func() {
		if err := codec.WriteMessage(healthy, "hi"); err != nil {
			t.Fatal(err)
		}
		if got, err := codec.ReadMessage(healthy); got != "quic:hi" || err != nil {
			t.Fatalf("healthy connection failed: %q, %v", got, err)
		}
	}
	check()
	for _, prefix := range [][]byte{nil, {0x81}, {4, 'a'}} {
		conn, stream := openStream(t, server.Addr(), roots, realtime.DefaultProtocol)
		if prefix != nil {
			if _, err := stream.Write(prefix); err != nil {
				t.Fatal(err)
			}
		}
		select {
		case <-conn.Context().Done():
		case <-time.After(3 * time.Second):
			t.Fatal("unfinished stream did not expire")
		}
	}
	check()
	stats := server.Stats()
	if stats.ActiveConnections != 1 || stats.StreamOpenTimeouts != 1 || stats.FrameReadTimeouts != 2 || stats.MessagesReceived != 2 || stats.MessagesSent != 2 {
		t.Fatalf("unexpected stats %+v", stats)
	}
}

func TestHalfClosePreservesFinalMessage(t *testing.T) {
	cfg, roots := loopbackConfig()
	server := startServer(t, cfg, echoTransport)
	_, stream := openStream(t, server.Addr(), roots, realtime.DefaultProtocol)
	codec := realtime.VarintCodec{}
	msg := strings.Repeat("b", 48<<10)
	if err := codec.WriteMessage(stream, msg); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := codec.ReadMessage(stream); got != "quic:"+msg || err != nil {
		t.Fatalf("final reply: %d bytes, %v", len(got), err)
	}
	if _, err := codec.ReadMessage(stream); err != io.EOF {
		t.Fatalf("missing FIN: %v", err)
	}
}

func TestWSSEndpointAndCallbacks(t *testing.T) {
	cfg, roots := loopbackConfig()
	cfg.Transports = realtime.WSS
	cfg.WebSocketPath = "/live"
	var admissions atomic.Int32
	disconnected := make(chan uint64, 3)
	server := startServer(t, cfg, func(o *realtime.Options) {
		o.Fallback = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusGone) })
		o.OnConnect = func(context.Context, realtime.Connection) error {
			if admissions.Add(1) == 1 {
				return errors.New("declined")
			}
			return nil
		}
		o.OnMessage = func(ctx context.Context, c realtime.Connection, text string) error {
			if text == "fail" {
				panic("callback failed")
			}
			return c.Send(ctx, text)
		}
		o.OnDisconnect = func(c realtime.Connection) { disconnected <- c.ID() }
	})
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	dialer := websocket.Dialer{TLSClientConfig: &tls.Config{RootCAs: roots}}
	addr := "wss://" + server.Addr()
	_, resp, err := dialer.DialContext(ctx, addr+"/ws", nil)
	if resp != nil {
		defer resp.Body.Close()
	}
	if err == nil || resp == nil || resp.StatusCode != http.StatusGone {
		t.Fatal("unused path did not reach fallback")
	}
	for i, text := range []string{"declined", "fail", "ok"} {
		c, _, err := dialer.DialContext(ctx, addr+cfg.WebSocketPath, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		deadline, _ := ctx.Deadline()
		if err := c.SetReadDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		if i > 0 {
			if err := c.WriteMessage(websocket.TextMessage, []byte(text)); err != nil {
				t.Fatal(err)
			}
		}
		_, reply, err := c.ReadMessage()
		if i == 2 {
			if err != nil || string(reply) != "ok" {
				t.Fatalf("healthy peer: %v", err)
			}
		} else {
			var timeout net.Error
			if err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
				t.Fatalf("peer %d not closed promptly", i)
			}
		}
		_ = c.Close()
		if i > 0 {
			select {
			case id := <-disconnected:
				if id != uint64(i+1) {
					t.Fatalf("wrong disconnect ID %d", id)
				}
			case <-ctx.Done():
				t.Fatal("missing disconnect callback")
			}
		}
	}
	stats := server.Stats()
	if stats.CallbackPanics != 1 || stats.ActiveConnections != 0 || stats.MessagesReceived != 2 || stats.MessagesSent != 1 {
		t.Fatalf("unexpected stats %+v", stats)
	}
}

func TestConfigurationAndClose(t *testing.T) {
	cfg, _ := loopbackConfig()
	for _, name := range []string{"handler", "path", "protocol", "timeout"} {
		test := cfg
		opt := echoTransport
		switch name {
		case "handler":
			opt = nil
		case "path":
			test.WebSocketPath = "/a/../b"
		case "protocol":
			test.Codec = realtime.VarintCodec{}
		case "timeout":
			opt = func(o *realtime.Options) { echoTransport(o); o.WriteTimeout = -time.Second }
		}
		if s, err := realtime.Listen(test, opt); err == nil {
			_ = s.Close()
			t.Fatalf("accepted bad %s", name)
		}
	}
	s, err := realtime.Listen(cfg, echoTransport)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Addr = s.Addr()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Serve(t.Context()); err == nil {
		t.Fatal("served a closed listener")
	}
	startServer(t, cfg, echoTransport)
}

func TestDisconnectDuringWSSCallback(t *testing.T) {
	cfg, roots := loopbackConfig()
	cfg.Transports = realtime.WSS
	started, finished := make(chan struct{}), make(chan struct{})
	server := startServer(t, cfg, func(o *realtime.Options) {
		o.OnMessage = func(ctx context.Context, _ realtime.Connection, _ string) error {
			close(started)
			<-ctx.Done()
			close(finished)
			return ctx.Err()
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	dialer := websocket.Dialer{TLSClientConfig: &tls.Config{RootCAs: roots}}
	conn, _, err := dialer.DialContext(ctx, "wss://"+server.Addr()+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.WriteMessage(websocket.TextMessage, []byte("begin")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("callback never started")
	}
	_ = conn.Close()
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("callback outlived disconnected peer")
	}
}

func TestStopAcceptingBeforeWaiting(t *testing.T) {
	cfg, roots := loopbackConfig()
	disconnecting, release := make(chan struct{}), make(chan struct{})
	server := startServer(t, cfg, func(o *realtime.Options) {
		echoTransport(o)
		o.OnDisconnect = func(realtime.Connection) { close(disconnecting); <-release }
	})
	defer close(release)
	checkQUICEcho(t, server.Addr(), roots)
	select {
	case <-disconnecting:
	case <-time.After(3 * time.Second):
		t.Fatal("missing disconnect")
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	// Wait for the TCP listener to stop accepting while cleanup is blocked.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	for {
		tcp, err := (&net.Dialer{}).DialContext(ctx, "tcp", server.Addr())
		if ctx.Err() != nil {
			t.Fatal("listener stayed open")
		}
		if err != nil {
			break
		}
		tcp.Close()
	}
	attempt, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	c, err := dialLoopback(t, attempt, server.Addr(), &tls.Config{RootCAs: roots, NextProtos: []string{realtime.DefaultProtocol}})
	if err == nil {
		_ = c.CloseWithError(0, "")
		t.Fatal("accepted a new handshake during shutdown")
	}
}

func TestHalfCloseFinishesExternalPush(t *testing.T) {
	t.Run("finish", func(t *testing.T) { halfCloseExternalPush(t, false) })
	t.Run("stop reading", func(t *testing.T) { halfCloseExternalPush(t, true) })
}

func halfCloseExternalPush(t *testing.T, stopReading bool) {
	cfg, roots := loopbackConfig()
	cfg.Transports = realtime.QUIC
	ready := make(chan realtime.Connection, 1)
	started, release := make(chan struct{}), make(chan struct{})
	server := startServer(t, cfg, func(o *realtime.Options) {
		o.MaxPendingSends = 1
		o.NewProcessor = func(context.Context, realtime.ConnectionInfo) (realtime.MessageProcessor, error) {
			return realtime.MessageProcessor{Inbound: identity, Outbound: func(ctx context.Context, msg string) (string, error) {
				close(started)
				select {
				case <-release:
					return "processed " + msg, nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}}, nil
		}
		o.OnMessage = func(_ context.Context, c realtime.Connection, _ string) error {
			ready <- c
			return nil
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, stream := openStream(t, server.Addr(), roots, realtime.DefaultProtocol)
	codec := realtime.VarintCodec{}
	if err := codec.WriteMessage(stream, "start"); err != nil {
		t.Fatal(err)
	}
	var c realtime.Connection
	select {
	case c = <-ready:
	case <-ctx.Done():
		t.Fatal("missing connection")
	}
	result := make(chan error, 1)
	go func() { result <- c.Send(ctx, "push") }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("push not started")
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	// The active push occupies the only slot. Wait for the server to observe
	// the FIN and reject new sends before letting the processor return.
	waitFor(t, func() bool {
		err := c.Send(ctx, "late")
		if !errors.Is(err, realtime.ErrBackpressure) && !errors.Is(err, realtime.ErrClosed) {
			t.Fatalf("unexpected late send: %v", err)
		}
		return errors.Is(err, realtime.ErrClosed)
	})
	if stopReading {
		stream.CancelRead(1)
		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) || ctx.Err() != nil {
				t.Fatalf("unexpected stop result: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("remote stop did not interrupt the draining writer")
		}
		if server.Stats().MessagesSent != 0 {
			t.Fatal("interrupted writer reported success")
		}
		return
	}
	close(release)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("active push failed: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("push did not finish")
	}
	if got, err := codec.ReadMessage(stream); err != nil || got != "processed push" {
		t.Fatalf("final push: %q, %v", got, err)
	}
	if _, err := codec.ReadMessage(stream); err != io.EOF {
		t.Fatalf("expected FIN after one push, got %v", err)
	}
}

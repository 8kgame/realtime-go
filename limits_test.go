package realtime_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/8kgame/realtime-go"
	"github.com/gorilla/websocket"
)

func requireHandshakeRejection(t *testing.T, s *realtime.Server, roots *x509.CertPool, mode realtime.Transport) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	tc := &tls.Config{RootCAs: roots}
	if mode == realtime.QUIC {
		tc.NextProtos = []string{realtime.DefaultProtocol}
		c, err := dialLoopback(t, ctx, s.Addr(), tc)
		if err == nil {
			_ = c.CloseWithError(0, "")
			t.Fatal("unexpected QUIC handshake")
		}
	} else {
		d := websocket.Dialer{TLSClientConfig: tc}
		c, resp, err := d.DialContext(ctx, "wss://"+s.Addr()+"/ws", nil)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if err == nil {
			_ = c.Close()
			t.Fatal("unexpected WSS upgrade")
		}
		if resp != nil {
			t.Fatal("rejected handshake reached HTTP")
		}
	}
	if ctx.Err() != nil {
		t.Fatalf("handshake not promptly rejected: %v", ctx.Err())
	}
}

func TestSharedHandshakeCapacity(t *testing.T) {
	cfg, roots := loopbackConfig()
	var udpAttempts atomic.Uint64
	s := startServer(t, cfg, func(o *realtime.Options) {
		o.AllowHandshake = func(addr net.Addr) bool {
			if addr.Network() == "udp" {
				udpAttempts.Add(1)
			}
			return true
		}
		o.MaxPendingHandshakes = 1
		o.HandshakeTimeout = 400 * time.Millisecond
		echoTransport(o)
	})
	// A socket waiting for TLS consumes a slot before HTTP sees any headers.
	raw, err := net.DialTimeout("tcp", s.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	waitFor(t, func() bool { return s.Stats().PendingHandshakes == 1 })
	requireHandshakeRejection(t, s, roots, realtime.WSS)
	requireHandshakeRejection(t, s, roots, realtime.QUIC)
	waitFor(t, func() bool { return s.Stats().PendingHandshakes == 0 })

	// A rejected QUIC handshake may have multiple Initial packets. The
	// transport invokes the gate for each attempt until it creates a session.
	rejected := s.Stats().HandshakeRejections
	if udpAttempts.Load() == 0 || rejected != 1+udpAttempts.Load() {
		t.Fatalf("unexpected rejections: %d for %d QUIC attempts and one TCP attempt", rejected, udpAttempts.Load())
	}

	// Completing TLS without an HTTP request remains bounded as well.
	incomplete, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", s.Addr(), &tls.Config{RootCAs: roots})
	if err != nil {
		t.Fatal(err)
	}
	defer incomplete.Close()
	if s.Stats().PendingHandshakes != 1 {
		t.Fatal("released handshake before the upgrade")
	}
	waitFor(t, func() bool { return s.Stats().PendingHandshakes == 0 })

	// A failed QUIC handshake must return its slot, as must both successful
	// handshakes even while their application sessions are still open.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	c, err := dialLoopback(t, ctx, s.Addr(), &tls.Config{RootCAs: roots, NextProtos: []string{"other/1"}})
	if err == nil {
		_ = c.CloseWithError(0, "")
		t.Fatal("unexpected protocol accepted")
	}
	waitFor(t, func() bool { return s.Stats().PendingHandshakes == 0 })
	_ = dialWS(t, s, roots)
	waitFor(t, func() bool { return s.Stats().PendingHandshakes == 0 && s.Stats().ActiveConnections == 1 })
	_, stream := openStream(t, s.Addr(), roots, realtime.DefaultProtocol)
	if err := (realtime.VarintCodec{}).WriteMessage(stream, "ok"); err != nil {
		t.Fatal(err)
	}
	if got, err := (realtime.VarintCodec{}).ReadMessage(stream); err != nil || got != "quic:ok" {
		t.Fatalf("recovered session: %q %v", got, err)
	}
	if stats := s.Stats(); stats.PendingHandshakes != 0 || stats.HandshakeRejections != rejected || stats.ActiveConnections != 2 {
		t.Fatalf("unexpected admission stats: %+v", stats)
	}
}

func TestHandshakeFilterBeforeSharedRate(t *testing.T) {
	cfg, roots := loopbackConfig()
	var attempts atomic.Int32
	s := startServer(t, cfg, func(o *realtime.Options) {
		o.HandshakesPerSecond = 1
		o.AllowHandshake = func(addr net.Addr) bool {
			if addr == nil {
				t.Error("missing peer address")
			}
			switch attempts.Add(1) {
			case 1:
				return false
			case 2:
				panic("failed")
			}
			return true
		}
		echoTransport(o)
	})
	requireHandshakeRejection(t, s, roots, realtime.WSS)
	requireHandshakeRejection(t, s, roots, realtime.WSS)
	_, stream := openStream(t, s.Addr(), roots, realtime.DefaultProtocol)
	requireHandshakeRejection(t, s, roots, realtime.WSS)
	if err := (realtime.VarintCodec{}).WriteMessage(stream, "ok"); err != nil {
		t.Fatal(err)
	}
	if got, err := (realtime.VarintCodec{}).ReadMessage(stream); err != nil || got != "quic:ok" {
		t.Fatalf("established session interrupted: %q %v", got, err)
	}
	if stats := s.Stats(); stats.HandshakeRejections != 3 || stats.CallbackPanics != 1 || stats.PendingHandshakes != 0 {
		t.Fatalf("unexpected handshake stats: %+v", stats)
	}
}

func TestPerConnectionMessageRate(t *testing.T) {
	cfg, roots := loopbackConfig()
	s, err := realtime.ListenBinary(cfg, binaryEcho, func(o *realtime.BinaryOptions) {
		o.MessagesPerSecond = 1
		o.MessageBurst = 2
	})
	if err != nil {
		t.Fatal(err)
	}
	serve(t, s)
	c, stream := openStream(t, s.Addr(), roots, realtime.DefaultBinaryProtocol)
	ws := dialWS(t, s, roots)
	codec := realtime.BinaryVarintCodec{}
	for i := range 3 {
		if err := codec.WriteMessage(stream, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
		if err := ws.WriteMessage(websocket.BinaryMessage, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			break
		}
		if got, err := codec.ReadMessage(stream); err != nil || len(got) != 1 || got[0] != byte(i) {
			t.Fatalf("QUIC echo %d: %v %v", i, got, err)
		}
		if _, got, err := ws.ReadMessage(); err != nil || len(got) != 1 || got[0] != byte(i) {
			t.Fatalf("WSS echo %d: %v %v", i, got, err)
		}
	}
	requireQUICClose(t, c, 1008)
	requireCloseCode(t, requireWSClose(t, ws), websocket.ClosePolicyViolation)
	waitFor(t, func() bool { return s.Stats().ActiveConnections == 0 })
	if stats := s.Stats(); stats.MessagesReceived != 4 || stats.MessagesSent != 4 || stats.RateLimitRejections != 2 {
		t.Fatalf("unexpected rate stats: %+v", stats)
	}
}

func TestFirstMessageAndIdleDeadlines(t *testing.T) {
	cfg, roots := loopbackConfig()
	s := startServer(t, cfg, func(o *realtime.Options) {
		o.FirstMessageTimeout = 250 * time.Millisecond
		o.IdleTimeout = 250 * time.Millisecond
		echoTransport(o)
	})
	// QUIC includes waiting for stream data and a partial first message.
	for _, prefix := range [][]byte{nil, {3, 'a'}} {
		c, stream := openStream(t, s.Addr(), roots, realtime.DefaultProtocol)
		if prefix != nil {
			if _, err := stream.Write(prefix); err != nil {
				t.Fatal(err)
			}
		}
		requireQUICClose(t, c, 0)
	}
	c, stream := openStream(t, s.Addr(), roots, realtime.DefaultProtocol)
	if err := (realtime.VarintCodec{}).WriteMessage(stream, "ok"); err != nil {
		t.Fatal(err)
	}
	if got, err := (realtime.VarintCodec{}).ReadMessage(stream); err != nil || got != "quic:ok" {
		t.Fatalf("QUIC reply: %q %v", got, err)
	}
	requireQUICClose(t, c, 0)

	// Repeated control frames cannot keep a quiet application session open.
	for _, active := range []bool{false, true} {
		ws := dialWS(t, s, roots)
		if active {
			if err := ws.WriteMessage(websocket.TextMessage, []byte("ok")); err != nil {
				t.Fatal(err)
			}
			if _, got, err := ws.ReadMessage(); err != nil || string(got) != "wss:ok" {
				t.Fatalf("WSS reply: %q %v", got, err)
			}
		}
		pongs := 0
		ws.SetPongHandler(func(string) error { pongs++; return nil })
		for range 20 {
			if err := ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second)); err != nil {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		// Check before stopping to wait for the close. A timer renewed on
		// each ping would only expire after the ping loop ended.
		stats := s.Stats()
		if stats.FirstMessageTimeouts != 3 || (active && stats.IdleTimeouts != 2) {
			t.Fatalf("control frames extended the deadline: %+v", stats)
		}
		requireWSClose(t, ws)
		if pongs == 0 {
			t.Fatal("no control frames processed")
		}
	}
	waitFor(t, func() bool { return s.Stats().ActiveConnections == 0 })
	if stats := s.Stats(); stats.FirstMessageTimeouts != 3 || stats.IdleTimeouts != 2 ||
		stats.FrameReadTimeouts != 0 || stats.StreamOpenTimeouts != 0 || stats.MessagesReceived != 2 {
		t.Fatalf("unexpected read stats: %+v", stats)
	}
}

func TestCompleteMessagesRenewIdleDeadline(t *testing.T) {
	cfg, roots := loopbackConfig()
	s := startServer(t, cfg, func(o *realtime.Options) {
		o.IdleTimeout = 400 * time.Millisecond
		echoTransport(o)
	})
	ws := dialWS(t, s, roots)
	_, stream := openStream(t, s.Addr(), roots, realtime.DefaultProtocol)
	codec := realtime.VarintCodec{}
	for i := range 5 {
		if i > 0 {
			time.Sleep(125 * time.Millisecond)
		}
		if err := ws.WriteMessage(websocket.TextMessage, []byte("ok")); err != nil {
			t.Fatal(err)
		}
		if _, got, err := ws.ReadMessage(); err != nil || string(got) != "wss:ok" {
			t.Fatalf("WSS reply: %q %v", got, err)
		}
		if err := codec.WriteMessage(stream, "ok"); err != nil {
			t.Fatal(err)
		}
		if got, err := codec.ReadMessage(stream); err != nil || got != "quic:ok" {
			t.Fatalf("QUIC reply: %q %v", got, err)
		}
	}
	if stats := s.Stats(); stats.IdleTimeouts != 0 || stats.MessagesReceived != 10 {
		t.Fatalf("unexpected activity stats: %+v", stats)
	}
}

func TestWSSFrameDeadlineLeavesQuietPeersAlone(t *testing.T) {
	cfg, roots := loopbackConfig()
	cfg.Transports = realtime.WSS
	s := startServer(t, cfg, func(o *realtime.Options) {
		o.FrameReadTimeout = 120 * time.Millisecond
		o.WriteTimeout = 80 * time.Millisecond
		echoTransport(o)
	})
	quiet, incomplete := dialWS(t, s, roots), dialWS(t, s, roots)
	// A completed send must disarm the write timer before the next message.
	if err := quiet.WriteMessage(websocket.TextMessage, []byte("begin")); err != nil {
		t.Fatal(err)
	}
	if _, got, err := quiet.ReadMessage(); err != nil || string(got) != "wss:begin" {
		t.Fatalf("initial reply: %q %v", got, err)
	}
	if err := quiet.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	writer, err := incomplete.NextWriter(websocket.TextMessage)
	if err != nil {
		t.Fatal(err)
	}
	// Flush a non-final frame while withholding the continuation.
	if _, err := writer.Write(make([]byte, 16<<10)); err != nil {
		t.Fatal(err)
	}
	requireWSClose(t, incomplete)
	if stats := s.Stats(); stats.FrameReadTimeouts != 1 || stats.MessagesReceived != 1 {
		t.Fatalf("unexpected partial frame stats: %+v", stats)
	}
	if err := quiet.WriteMessage(websocket.TextMessage, []byte("ok")); err != nil {
		t.Fatal(err)
	}
	if _, got, err := quiet.ReadMessage(); err != nil || string(got) != "wss:ok" {
		t.Fatalf("quiet session interrupted: %q %v", got, err)
	}
}

func TestInvalidLimits(t *testing.T) {
	cfg, _ := loopbackConfig()
	for _, opt := range []func(*realtime.Options){
		func(o *realtime.Options) { o.MaxPendingHandshakes = -1 },
		func(o *realtime.Options) { o.HandshakeTimeout = -time.Second },
		func(o *realtime.Options) { o.HandshakesPerSecond = -1 },
		func(o *realtime.Options) { o.HandshakeBurst = 1 },
		func(o *realtime.Options) { o.FirstMessageTimeout = -time.Second },
		func(o *realtime.Options) { o.IdleTimeout = -time.Second },
		func(o *realtime.Options) { o.MessagesPerSecond = -1 },
		func(o *realtime.Options) { o.MessageBurst = 1 },
	} {
		if s, err := realtime.Listen(cfg, echoTransport, opt); err == nil {
			_ = s.Close()
			t.Fatal("invalid limits accepted")
		}
	}
}

func TestHTTPBodyWaitReleasesHandshake(t *testing.T) {
	cfg, roots := loopbackConfig()
	cfg.Transports = realtime.WSS
	s := startServer(t, cfg, func(o *realtime.Options) {
		o.MaxPendingHandshakes = 1
		o.HandshakeTimeout = 200 * time.Millisecond
		echoTransport(o)
	})
	for _, path := range []string{"/ws", "/fallback"} {
		t.Run(path, func(t *testing.T) {
			c, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", s.Addr(), &tls.Config{RootCAs: roots})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if _, err := c.Write([]byte("POST " + path + " HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\na")); err != nil {
				t.Fatal(err)
			}
			waitFor(t, func() bool { return s.Stats().PendingHandshakes == 0 })
			if s.Stats().ActiveConnections != 0 {
				t.Fatal("incomplete request entered a session")
			}
		})
	}
	checkWSSEcho(t, s.Addr(), roots)
}

func TestWSSFrameDeadlineIncludesPartialHeader(t *testing.T) {
	cfg, roots := loopbackConfig()
	cfg.Transports = realtime.WSS
	s := startServer(t, cfg, func(o *realtime.Options) {
		o.FrameReadTimeout = 120 * time.Millisecond
		echoTransport(o)
	})
	ws := dialWS(t, s, roots)
	if err := ws.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	// Pause after the first byte of a text frame, before NextReader can
	// return a message reader. No first-message or inactivity limit is set.
	if _, err := ws.NetConn().Write([]byte{0x81}); err != nil {
		t.Fatal(err)
	}
	requireWSClose(t, ws)
	if stats := s.Stats(); stats.FrameReadTimeouts != 1 || stats.MessagesReceived != 0 {
		t.Fatalf("unexpected partial header stats: %+v", stats)
	}
}

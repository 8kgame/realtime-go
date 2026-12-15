package realtime_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/8kgame/realtime-go"
	"github.com/gorilla/websocket"
)

func loopbackConfig() (realtime.Config, *x509.CertPool) {
	fixture := httptest.NewTLSServer(http.NotFoundHandler())
	defer fixture.Close()
	roots := x509.NewCertPool()
	roots.AddCert(fixture.Certificate())
	return realtime.Config{Addr: "127.0.0.1:0", Certificate: fixture.TLS.Certificates[0]}, roots
}

func echoTransport(o *realtime.Options) {
	o.OnMessage = func(ctx context.Context, c realtime.Connection, msg string) error {
		return c.Send(ctx, c.Transport()+":"+msg)
	}
}

// An ephemeral UDP port may already be used by a TCP client and vice
// versa. Check both before reserving one for the duration of the test.
func occupyOne(t *testing.T, addr string, occupied realtime.Transport) string {
	t.Helper()
	for range 16 {
		tcp, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		bound := tcp.Addr().String()
		udp, err := net.ListenPacket("udp", bound)
		if err != nil {
			_ = tcp.Close()
			if errors.Is(err, syscall.EADDRINUSE) {
				continue
			}
			t.Fatal(err)
		}
		var keep, release io.Closer = tcp, udp
		if occupied == realtime.QUIC {
			keep, release = release, keep
		}
		t.Cleanup(func() { _ = keep.Close() })
		if err := release.Close(); err != nil {
			t.Fatal(err)
		}
		return bound
	}
	t.Fatal("no shared loopback port available")
	return ""
}

func TestTransportModes(t *testing.T) {
	const both = realtime.QUIC | realtime.WSS
	for _, tc := range []struct {
		name string
		mode realtime.Transport
	}{
		{"default", 0}, {"both", both}, {"quic-only", realtime.QUIC}, {"wss-only", realtime.WSS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, roots := loopbackConfig()
			cfg.Transports = tc.mode
			// Keep the disabled transport's port occupied throughout the test.
			switch tc.mode {
			case realtime.QUIC:
				cfg.Addr = occupyOne(t, cfg.Addr, realtime.WSS)
			case realtime.WSS:
				cfg.Addr = occupyOne(t, cfg.Addr, realtime.QUIC)
			}
			s, err := realtime.Listen(cfg, echoTransport)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- s.Serve(ctx) }()
			addr := s.Addr()
			t.Cleanup(func() {
				cancel()
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("shutdown timed out")
				}
				if tc.mode != realtime.QUIC {
					tcp, err := net.Listen("tcp", addr)
					if err != nil {
						t.Fatalf("TCP port still held: %v", err)
					}
					tcp.Close()
				}
				if tc.mode != realtime.WSS {
					udp, err := net.ListenPacket("udp", addr)
					if err != nil {
						t.Fatalf("UDP port still held: %v", err)
					}
					udp.Close()
				}
			})
			if tc.mode != 0 && tc.mode != both && addr != cfg.Addr {
				t.Fatalf("listening on %s, requested %s", addr, cfg.Addr)
			}
			if tc.mode != realtime.WSS {
				t.Run("quic", func(t *testing.T) {
					t.Parallel()
					checkQUICEcho(t, addr, roots)
				})
			}
			if tc.mode != realtime.QUIC {
				t.Run("wss", func(t *testing.T) {
					t.Parallel()
					checkWSSEcho(t, addr, roots)
				})
			}
		})
	}
}

func checkQUICEcho(t *testing.T, addr string, roots *x509.CertPool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := dialLoopback(t, ctx, addr, &tls.Config{
		RootCAs: roots, NextProtos: []string{realtime.DefaultProtocol},
	})
	if err != nil {
		t.Fatalf("QUIC handshake: %v", err)
	}
	defer conn.CloseWithError(0, "")
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deadline, _ := ctx.Deadline()
	if err := stream.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(stream)
	// Exercise a multi-byte length prefix and verify the next message boundary.
	for _, message := range []string{strings.Repeat("🌙", 40), "sun"} {
		frame := binary.AppendUvarint(nil, uint64(len(message)))
		if _, err := stream.Write(append(frame, message...)); err != nil {
			t.Fatal(err)
		}
		want := "quic:" + message
		n, err := binary.ReadUvarint(reader)
		if err != nil || n != uint64(len(want)) {
			t.Fatalf("reply length = %d, want %d, error = %v", n, len(want), err)
		}
		data := make([]byte, n)
		if _, err := io.ReadFull(reader, data); err != nil || string(data) != want {
			t.Fatalf("reply = %q, want %q, error = %v", data, want, err)
		}
	}
}

func checkWSSEcho(t *testing.T, addr string, roots *x509.CertPool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dialer := websocket.Dialer{TLSClientConfig: &tls.Config{RootCAs: roots}}
	conn, _, err := dialer.DialContext(ctx, "wss://"+addr+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if err := conn.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte("star")); err != nil {
		t.Fatal(err)
	}
	kind, data, err := conn.ReadMessage()
	if err != nil || kind != websocket.TextMessage || string(data) != "wss:star" {
		t.Fatalf("unexpected reply type %d, data %q, error %v", kind, data, err)
	}
}

func TestListenFailureReleasesPort(t *testing.T) {
	cfg, _ := loopbackConfig()
	cfg.Addr = occupyOne(t, cfg.Addr, realtime.QUIC)
	cfg.Transports = realtime.QUIC | realtime.WSS
	expectListenFailure(t, cfg, "dual mode started with UDP unavailable")
	tcp, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		t.Fatalf("partial startup retained TCP port: %v", err)
	}
	tcp.Close()
}

func TestUnknownTransportRejected(t *testing.T) {
	cfg, _ := loopbackConfig()
	cfg.Transports = realtime.WSS | 0x80
	expectListenFailure(t, cfg, "unknown transport silently ignored")
}

func expectListenFailure(t *testing.T, cfg realtime.Config, reason string) {
	t.Helper()
	s, err := realtime.Listen(cfg, echoTransport)
	if err != nil {
		return
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	done := make(chan struct{})
	go func() {
		_ = s.Serve(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Error("failed to clean up unexpected listener")
	}
	t.Fatal(reason)
}

package realtime_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/8kgame/realtime-go"
	"github.com/gorilla/websocket"
)

func identity(_ context.Context, text string) (string, error) { return text, nil }

func TestProcessorBothTransports(t *testing.T) {
	cfg, roots := loopbackConfig()
	var created, processed, closed atomic.Int32
	s := startServer(t, cfg, func(o *realtime.Options) {
		o.RequireProcessor = true
		o.NewProcessor = func(_ context.Context, info realtime.ConnectionInfo) (realtime.MessageProcessor, error) {
			created.Add(1)
			if info.ID == 0 {
				t.Error("missing connection identity")
			}
			return realtime.MessageProcessor{
				Inbound: func(_ context.Context, text string) (string, error) {
					return "received " + text, nil
				},
				Outbound: func(_ context.Context, text string) (string, error) {
					return info.Transport + ":" + text, nil
				},
				Close: func() { closed.Add(1) },
			}, nil
		}
		o.OnMessage = func(ctx context.Context, c realtime.Connection, msg string) error {
			text, ok := strings.CutPrefix(msg, "received ")
			if !ok {
				t.Error("unprocessed message dispatched")
			}
			processed.Add(1)
			return c.Send(ctx, text)
		}
	})
	checkQUICEcho(t, s.Addr(), roots)
	checkWSSEcho(t, s.Addr(), roots)
	if created.Load() != 2 || processed.Load() != 3 {
		t.Fatal("unexpected processing count")
	}
	waitFor(t, func() bool { return closed.Load() == 2 })
}

func waitFor(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("condition did not become true")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestProcessorRejectsWithoutBypass(t *testing.T) {
	for _, stage := range []string{"init", "missing", "invalid", "inbound", "panic", "outbound", "oversize"} {
		t.Run(stage, func(t *testing.T) {
			cfg, roots := loopbackConfig()
			cfg.Transports = realtime.WSS
			var connected, calls, closed atomic.Int32
			declined := errors.New("declined")
			s := startServer(t, cfg, func(o *realtime.Options) {
				o.NewProcessor = func(context.Context, realtime.ConnectionInfo) (realtime.MessageProcessor, error) {
					p := realtime.MessageProcessor{Inbound: identity, Outbound: identity, Close: func() { closed.Add(1) }}
					switch stage {
					case "init":
						return p, declined
					case "missing":
						p.Outbound = nil
					case "invalid":
						p.Inbound = func(context.Context, string) (string, error) { return "\xff", nil }
					case "inbound":
						p.Inbound = func(context.Context, string) (string, error) { return "rejected", declined }
					case "panic":
						p.Inbound = func(context.Context, string) (string, error) { panic("failed") }
					case "outbound":
						p.Outbound = func(context.Context, string) (string, error) { return "rejected", declined }
					case "oversize":
						p.Outbound = func(context.Context, string) (string, error) {
							return strings.Repeat("a", realtime.MaxMessageBytes+1), nil
						}
					}
					return p, nil
				}
				o.OnConnect = func(context.Context, realtime.Connection) error { connected.Add(1); return nil }
				o.OnMessage = func(ctx context.Context, c realtime.Connection, text string) error {
					calls.Add(1)
					if err := c.Send(ctx, text); !errors.Is(err, realtime.ErrProcessing) {
						t.Errorf("unexpected send result: %v", err)
					}
					return nil
				}
			})
			d := websocket.Dialer{TLSClientConfig: &tls.Config{RootCAs: roots}}
			c, _, err := d.DialContext(t.Context(), "wss://"+s.Addr()+"/ws", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if err = c.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
				t.Fatal(err)
			}
			initFailure := stage == "init" || stage == "missing"
			if !initFailure {
				if err = c.WriteMessage(websocket.TextMessage, []byte("sample")); err != nil {
					t.Fatal(err)
				}
			}
			_, _, err = c.ReadMessage()
			var timeout net.Error
			if err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
				t.Fatalf("expected immediate close, got %v", err)
			}
			waitFor(t, func() bool { return closed.Load() == 1 })
			var wantCalls int32
			if stage == "outbound" || stage == "oversize" {
				wantCalls = 1
			}
			stats := s.Stats()
			if (connected.Load() == 0) != initFailure || calls.Load() != wantCalls || stats.ProcessingFailures != 1 || stats.MessagesSent != 0 || (stats.CallbackPanics == 1) != (stage == "panic") {
				t.Fatalf("connects %d, calls %d, stats %+v", connected.Load(), calls.Load(), stats)
			}
		})
	}
}

func TestAdmissionLimitPreservesLivePeers(t *testing.T) {
	cfg, roots := loopbackConfig()
	s := startServer(t, cfg, func(o *realtime.Options) { o.MaxConnections = 1; echoTransport(o) })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	d := websocket.Dialer{TLSClientConfig: &tls.Config{RootCAs: roots}}
	addr := "wss://" + s.Addr() + "/ws"
	first, _, err := d.DialContext(ctx, addr, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if err = first.SetReadDeadline(time.Now().Add(4 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, resp, err := d.DialContext(ctx, addr, nil)
	if resp != nil {
		resp.Body.Close()
	}
	if err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatal("capacity not enforced on upgrade")
	}
	rejected, err := dialLoopback(t, ctx, s.Addr(), &tls.Config{RootCAs: roots, NextProtos: []string{realtime.DefaultProtocol}})
	if err != nil {
		t.Fatal(err)
	}
	defer rejected.CloseWithError(0, "")
	select {
	case <-rejected.Context().Done():
	case <-ctx.Done():
		t.Fatal("excess connection retained")
	}
	if err = first.WriteMessage(websocket.TextMessage, []byte("still open")); err != nil {
		t.Fatal(err)
	}
	if _, text, err := first.ReadMessage(); err != nil || string(text) != "wss:still open" {
		t.Fatalf("busy listener dropped its active peer: %v", err)
	}
	if s.Stats().CapacityRejections != 2 {
		t.Fatalf("wrong rejection count: %+v", s.Stats())
	}
	first.Close()
	waitFor(t, func() bool { return s.Stats().ActiveConnections == 0 })
	checkQUICEcho(t, s.Addr(), roots)
}

// Closing a peer must abort a push even when it was started with a context
// independent of the connection. Cleanup must wait for the writer to exit.
func TestProcessorExternalPushCancellation(t *testing.T) {
	cfg, roots := loopbackConfig()
	cfg.Transports = realtime.QUIC
	peers := make(chan realtime.Connection, 1)
	started, cleaned := make(chan struct{}), make(chan struct{})
	var writing atomic.Bool
	s := startServer(t, cfg, func(o *realtime.Options) {
		o.NewProcessor = func(context.Context, realtime.ConnectionInfo) (realtime.MessageProcessor, error) {
			return realtime.MessageProcessor{
				Inbound: identity,
				Outbound: func(ctx context.Context, _ string) (string, error) {
					writing.Store(true)
					defer writing.Store(false)
					close(started)
					<-ctx.Done()
					return "", ctx.Err()
				},
				Close: func() {
					if writing.Load() {
						t.Error("cleanup overlapped an active push")
					}
					close(cleaned)
				},
			}, nil
		}
		o.OnMessage = func(_ context.Context, c realtime.Connection, _ string) error { peers <- c; return nil }
	})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	peer, stream := openStream(t, s.Addr(), roots, realtime.DefaultProtocol)
	if err := (realtime.VarintCodec{}).WriteMessage(stream, "start"); err != nil {
		t.Fatal(err)
	}
	var c realtime.Connection
	select {
	case c = <-peers:
	case <-ctx.Done():
		t.Fatal("missing session")
	}
	result := make(chan error, 1)
	go func() { result <- c.Send(ctx, "push") }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("push not started")
	}
	if err := peer.CloseWithError(0, ""); err != nil {
		t.Fatal(err)
	}
	select {
	case <-cleaned:
	case <-ctx.Done():
		t.Fatal("processor not released")
	}
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || ctx.Err() != nil {
			t.Fatalf("push failure: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("push outlived connection")
	}
	if s.Stats().MessagesSent != 0 {
		t.Fatal("canceled push counted as sent")
	}
	if !errors.Is(c.Send(ctx, "late"), realtime.ErrClosed) {
		t.Fatal("late send reached released processor")
	}
}

func TestProcessorWriteBudget(t *testing.T) {
	cfg, roots := loopbackConfig()
	results := make(chan error, 1)
	s := startServer(t, cfg, func(o *realtime.Options) {
		o.WriteTimeout = 40 * time.Millisecond
		o.NewProcessor = func(context.Context, realtime.ConnectionInfo) (realtime.MessageProcessor, error) {
			return realtime.MessageProcessor{Inbound: identity, Outbound: func(ctx context.Context, text string) (string, error) {
				<-ctx.Done()
				return text, nil
			}}, nil
		}
		o.OnMessage = func(ctx context.Context, c realtime.Connection, text string) error {
			err := c.Send(ctx, text)
			results <- err
			return err
		}
	})
	_, stream := openStream(t, s.Addr(), roots, realtime.DefaultProtocol)
	if err := (realtime.VarintCodec{}).WriteMessage(stream, "slow"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-results:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("send: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("processor did not observe the write deadline")
	}
	if _, err := (realtime.VarintCodec{}).ReadMessage(stream); err == nil {
		t.Fatal("late message was sent")
	}
}

func TestRequiredFactoryAndConnectionBudget(t *testing.T) {
	cfg, _ := loopbackConfig()
	for _, opt := range []func(*realtime.Options){
		func(o *realtime.Options) { o.RequireProcessor = true },
		func(o *realtime.Options) { o.MaxConnections = -1 },
	} {
		if s, err := realtime.Listen(cfg, echoTransport, opt); err == nil {
			s.Close()
			t.Fatal("invalid configuration accepted")
		}
	}
}

package realtime

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Stall a single outgoing record below TLS while Gorilla holds its control
// frame lock. Closing the socket must interrupt the blocked write.
type stalledListener struct {
	net.Listener
	stall   atomic.Bool
	started chan struct{}
}

func (l *stalledListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &stalledConn{Conn: c, listener: l, closed: make(chan struct{})}, nil
}

type stalledConn struct {
	net.Conn
	listener *stalledListener
	closed   chan struct{}
	once     sync.Once
}

func (c *stalledConn) Write(data []byte) (int, error) {
	if c.listener.stall.Swap(false) {
		close(c.listener.started)
		<-c.closed
		return 0, net.ErrClosed
	}
	return c.Conn.Write(data)
}

func (c *stalledConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func TestWSSWriteBudgetIncludesControlFrameLock(t *testing.T) {
	for _, name := range []string{"timeout", "caller deadline", "cancel"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ready := make(chan Connection, 1)
			disconnected := make(chan struct{})
			s := &sessionHandler[string]{Server: &Server{path: "/ws"}}
			s.opts.OnConnect = func(_ context.Context, c Connection) error { ready <- c; return nil }
			s.opts.OnDisconnect = func(Connection) { close(disconnected) }
			s.opts.OnMessage = func(context.Context, Connection, string) error { return nil }
			if name == "timeout" {
				s.opts.WriteTimeout = 50 * time.Millisecond
			}
			if err := s.opts.prepare(); err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewUnstartedServer(s.handler(ctx))
			stall := &stalledListener{Listener: srv.Listener, started: make(chan struct{})}
			srv.Listener = stall
			srv.StartTLS()
			defer srv.Close()
			roots := x509.NewCertPool()
			roots.AddCert(srv.Certificate())
			d := websocket.Dialer{TLSClientConfig: &tls.Config{RootCAs: roots}}
			peer, _, err := d.DialContext(ctx, "wss://"+srv.Listener.Addr().String()+"/ws", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			var c Connection
			select {
			case c = <-ready:
			case <-time.After(2 * time.Second):
				t.Fatal("missing session")
			}
			stall.stall.Store(true)
			if err := peer.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			select {
			case <-stall.started:
			case <-time.After(2 * time.Second):
				t.Fatal("server pong did not start")
			}
			sendCtx := ctx
			if name == "caller deadline" {
				var stop context.CancelFunc
				sendCtx, stop = context.WithTimeout(ctx, 50*time.Millisecond)
				defer stop()
			}
			want := context.DeadlineExceeded
			if name == "cancel" {
				var stop context.CancelFunc
				sendCtx, stop = context.WithCancel(ctx)
				defer stop()
				defer time.AfterFunc(50*time.Millisecond, stop).Stop()
				want = context.Canceled
			}
			result := make(chan error, 1)
			go func() { result <- c.Send(sendCtx, "blocked") }()
			select {
			case err := <-result:
				if !errors.Is(err, want) {
					t.Fatalf("send: %v, want %v", err, want)
				}
			case <-time.After(time.Second):
				t.Fatal("send outlived its write budget waiting for a pong")
			}
			select {
			case <-disconnected:
			case <-time.After(time.Second):
				t.Fatal("reader or writer outlived the connection")
			}
			if stats := s.Stats(); stats.WriteFailures != 1 || stats.MessagesSent != 0 || stats.ActiveConnections != 0 {
				t.Fatalf("unexpected stats: %+v", stats)
			}
			if err := c.Send(ctx, "late"); !errors.Is(err, ErrClosed) {
				t.Fatalf("reused interrupted writer: %v", err)
			}
		})
	}
}

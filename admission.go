package realtime

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

// A bucket is owned by one message dispatcher or protected by the shared
// handshake lock. Refill on demand, without timers or a queue.
type bucket struct {
	rate, burst, remaining float64
	last                   time.Time
}

func validRate(rate, burst int) bool {
	return rate >= 0 && burst >= 0 && (rate != 0 || burst == 0)
}

func newBucket(rate, burst int) bucket {
	if burst == 0 {
		burst = rate
	}
	return bucket{rate: float64(rate), burst: float64(burst), remaining: float64(burst)}
}

func (b *bucket) allow(now time.Time) bool {
	if b.rate == 0 {
		return true
	}
	if now.After(b.last) {
		b.remaining = min(b.burst, b.remaining+now.Sub(b.last).Seconds()*b.rate)
		b.last = now
	}
	if b.remaining < 1 {
		return false
	}
	b.remaining--
	return true
}

// Retain HTTP diagnostics while bounding log volume from failed handshakes.
// The logger serializes calls to its writer.
type httpLogWriter struct {
	out   io.Writer
	quota bucket
}

func boundedHTTPLog() *log.Logger {
	w := &httpLogWriter{out: log.Writer(), quota: newBucket(1, 4)}
	return log.New(w, log.Prefix(), log.Flags())
}

func (w *httpLogWriter) Write(p []byte) (int, error) {
	if !w.quota.allow(time.Now()) {
		return len(p), nil
	}
	return w.out.Write(p)
}

type handshakeGate struct {
	filter  func(net.Addr) bool
	limit   int64
	metrics *counters
	mu      sync.Mutex
	quota   bucket
}

func (h *handshakeGate) reserve(addr net.Addr) bool {
	if h.filter != nil {
		var allowed bool
		err := h.metrics.invoke(func() error { allowed = h.filter(addr); return nil })
		if err != nil || !allowed {
			h.metrics.handshakeRejections.Add(1)
			return false
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if (h.limit > 0 && h.metrics.pendingHandshakes.Load() >= h.limit) ||
		(h.quota.rate > 0 && !h.quota.allow(time.Now())) {
		h.metrics.handshakeRejections.Add(1)
		return false
	}
	h.metrics.pendingHandshakes.Add(1)
	return true
}

func (h *handshakeGate) release() { h.metrics.pendingHandshakes.Add(-1) }

type handshakeListener struct {
	net.Listener
	gate *handshakeGate
}

// Reject excess sockets before TLS or the HTTP server starts work.
func (l handshakeListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if l.gate.reserve(c.RemoteAddr()) {
			return &pendingConn{Conn: c, release: sync.OnceFunc(l.gate.release)}, nil
		}
		_ = c.Close()
	}
}

type pendingConn struct {
	net.Conn
	release func()
}

func (c *pendingConn) Close() error {
	c.release()
	return c.Conn.Close()
}

// An HTTP connection remains pending until closed or handed off to a
// WebSocket session, which already holds a separate session reservation.
func finishUpgrade(c net.Conn, state http.ConnState) {
	if state == http.StateHijacked {
		if tc, ok := c.(*tls.Conn); ok {
			if p, ok := tc.NetConn().(*pendingConn); ok {
				p.release()
			}
		}
	}
}

type handshakeKey struct{}

var errHandshakeRejected = errors.New("realtime: handshake rejected")

func (h *handshakeGate) quicContext(ctx context.Context, info *quic.ClientInfo) (context.Context, error) {
	if !h.reserve(info.RemoteAddr) {
		return nil, errHandshakeRejected
	}
	// The transport also cancels this context on failed handshakes. On
	// acceptance detach the callback and release the reservation directly.
	stop := context.AfterFunc(ctx, h.release)
	return context.WithValue(ctx, handshakeKey{}, stop), nil
}

func (h *handshakeGate) accepted(ctx context.Context) {
	if stop, ok := ctx.Value(handshakeKey{}).(func() bool); ok && stop() {
		h.release()
	}
}

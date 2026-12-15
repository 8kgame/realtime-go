package realtime

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrBackpressure means the send was rejected before writing any bytes.
	ErrBackpressure = errors.New("realtime: pending send limit reached")
	// ErrClosed means this connection no longer accepts messages.
	ErrClosed = errors.New("realtime: connection closed")
	// ErrInvalidMessage means a message is too large or is not UTF-8 text.
	ErrInvalidMessage = errors.New("realtime: invalid text message")
)

// Connection represents a single physical connection. IDs are local to one
// server. Transport returns "quic" or "wss". Send may be called concurrently.
// A successful write does not imply that the application received a message.
type Connection interface {
	ID() uint64
	Transport() string
	Send(ctx context.Context, text string) error
}

type wire interface {
	read() (string, error)
	write(string) error
	SetWriteDeadline(time.Time) error
	close()
}

type connection struct {
	id         uint64
	transport  string
	channel    wire
	done       chan struct{}
	once       sync.Once
	writer     chan struct{}
	draining   atomic.Bool
	pending    atomic.Int32
	maxPending int32
	timeout    time.Duration
	counters   *counters
	processor  *processing
	cancel     context.CancelFunc
}

func newConnection(id uint64, name string, w wire, opts *Options, metrics *counters) *connection {
	return &connection{
		id: id, transport: name, channel: w,
		done: make(chan struct{}), writer: make(chan struct{}, 1),
		maxPending: opts.MaxPendingSends, timeout: opts.WriteTimeout, counters: metrics,
	}
}

func (c *connection) ID() uint64        { return c.id }
func (c *connection) Transport() string { return c.transport }

func (c *connection) close() {
	c.once.Do(func() {
		close(c.done)
		if c.cancel != nil {
			c.cancel()
		}
		c.channel.close()
	})
}

func (c *connection) ready(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.draining.Load() {
		return ErrClosed
	}
	select {
	case <-c.done:
		return ErrClosed
	default:
		return nil
	}
}

func (c *connection) acquire(ctx context.Context, deadline time.Time) error {
	// Only allocate a timer for a contended writer.
	select {
	case c.writer <- struct{}{}:
		return nil
	default:
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case c.writer <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return ErrClosed
	case <-timer.C:
		return context.DeadlineExceeded
	}
}

func (c *connection) Send(ctx context.Context, text string) error {
	if !valid(text) {
		return ErrInvalidMessage
	}
	if err := c.ready(ctx); err != nil {
		return err
	}
	n := c.pending.Add(1)
	defer c.pending.Add(-1)
	if n > c.maxPending {
		c.counters.backpressure.Add(1)
		return ErrBackpressure
	}
	deadline := time.Now().Add(c.timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := c.acquire(ctx, deadline); err != nil {
		return err
	}
	defer func() { <-c.writer }()
	if err := c.ready(ctx); err != nil {
		return err
	}
	if !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}

	if c.processor != nil {
		var err error
		text, err = c.processor.outbound(ctx, deadline, text)
		if err != nil {
			c.close()
			return err
		}
		if err := c.ready(ctx); err != nil {
			c.close()
			return err
		}
	}
	err := c.channel.SetWriteDeadline(deadline)
	if err == nil {
		// Cancellation during a write can leave a partial message. Retire this
		// stream before releasing the writer, even if Close is still running.
		stop := context.AfterFunc(ctx, c.close)
		err = c.channel.write(text)
		if !stop() {
			c.close()
			err = ctx.Err()
		}
	}
	if err != nil {
		c.counters.writeFailures.Add(1)
		// Closing the underlying transport can cancel the session context.
		// Preserve the original write error if the caller was still active.
		cause := ctx.Err()
		c.close()
		if cause != nil {
			return cause
		}
		return err
	}
	c.counters.sent.Add(1)
	return nil
}

// A peer can finish sending and still be reading a response. Finish the
// active write, send a FIN and keep the connection alive for retransmissions.
func (c *connection) finishStream(ctx context.Context, stream io.Closer, timeout time.Duration) {
	c.draining.Store(true)
	drain, stop := context.WithTimeout(ctx, timeout)
	defer stop()
	select {
	case c.writer <- struct{}{}:
		err := stream.Close()
		<-c.writer
		if err != nil {
			return
		}
	case <-drain.Done():
		return
	case <-c.done:
		return
	}
	select {
	case <-drain.Done():
	case <-c.done:
	}
}

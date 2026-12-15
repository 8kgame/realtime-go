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
	// ErrInvalidMessage means a message exceeds the size limit or has an invalid type or encoding.
	ErrInvalidMessage = errors.New("realtime: invalid message")
)

// Connection is a text channel.
type Connection = Channel[string]

// BinaryConnection is a binary channel. Keep the payload unchanged until
// Send returns. The library never retains the caller's buffer after Send.
type BinaryConnection = Channel[[]byte]

// Channel represents a single physical connection. IDs are local to one
// server. Transport returns "quic" or "wss". Send may be called concurrently.
// A successful write does not imply that the application received a message.
type Channel[T Payload] interface {
	ID() uint64
	Transport() string
	Send(ctx context.Context, msg T) error
}

type wire[T Payload] interface {
	read() (T, error)
	write(T) error
	SetWriteDeadline(time.Time) error
	close()
}

type connection[T Payload] struct {
	id         uint64
	transport  string
	channel    wire[T]
	done       chan struct{}
	once       sync.Once
	writer     chan struct{}
	drain      chan struct{}
	pending    atomic.Int32
	maxPending int32
	timeout    time.Duration
	counters   *counters
	processor  *processing[T]
	cancel     context.CancelFunc
}

func newConnection[T Payload](id uint64, name string, w wire[T], opts *SessionOptions[T], metrics *counters) *connection[T] {
	return &connection[T]{
		id: id, transport: name, channel: w,
		done: make(chan struct{}), drain: make(chan struct{}), writer: make(chan struct{}, 1),
		maxPending: opts.MaxPendingSends, timeout: opts.WriteTimeout, counters: metrics,
	}
}

func (c *connection[T]) ID() uint64        { return c.id }
func (c *connection[T]) Transport() string { return c.transport }

func (c *connection[T]) close() { c.closeWith(c.channel.close) }

func (c *connection[T]) closeWith(closeWire func()) {
	c.once.Do(func() {
		close(c.done)
		if c.cancel != nil {
			c.cancel()
		}
		closeWire()
	})
}

func (c *connection[T]) ready(ctx context.Context) error {
	if err := c.live(ctx); err != nil {
		return err
	}
	select {
	case <-c.drain:
		return ErrClosed
	default:
		return nil
	}
}

// Once admitted, a writer may finish after a peer FIN. A full close or
// caller cancellation still interrupts it.
func (c *connection[T]) live(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-c.done:
		return ErrClosed
	default:
		return nil
	}
}

func (c *connection[T]) acquire(ctx context.Context, deadline time.Time) error {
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
	case <-c.drain:
		return ErrClosed
	case <-timer.C:
		return context.DeadlineExceeded
	}
}

func (c *connection[T]) Send(ctx context.Context, msg T) error {
	if !valid(msg) {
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
		msg, err = c.processor.outbound(ctx, deadline, msg)
		if err != nil {
			c.close()
			return err
		}
		if err := c.live(ctx); err != nil {
			c.close()
			return err
		}
	}
	// Gorilla applies its socket deadline only after acquiring its internal
	// write lock. Interrupt a blocked control frame at the same deadline.
	if _, ok := c.channel.(wsWire[T]); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	err := c.channel.SetWriteDeadline(deadline)
	if err == nil {
		// Cancellation during a write can leave a partial message. Retire this
		// stream before releasing the writer, even if Close is still running.
		stop := context.AfterFunc(ctx, c.close)
		err = c.channel.write(msg)
		if !stop() {
			// Retire the connection, but preserve a completed write. A
			// peer can read the final message and close before we return.
			c.close()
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
func (c *connection[T]) finishStream(ctx context.Context, stream io.Closer, timeout time.Duration) {
	close(c.drain)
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

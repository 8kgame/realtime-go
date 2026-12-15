package realtime

import (
	"context"
	"errors"
	"time"
)

// ConnectionInfo describes the new transport before it can send any messages.
type ConnectionInfo struct {
	ID        uint64
	Transport string
}

// MessageProcessor processes text messages.
type MessageProcessor = Processor[string]

// BinaryMessageProcessor processes binary messages. Treat input as read-only.
// Return an owned buffer or the unchanged input slice. Do not retain slices.
type BinaryMessageProcessor = Processor[[]byte]

// Processor provides optional per-connection processing after framing
// and before application dispatch, and before framing an outgoing message.
// Both directions are required when a factory is configured. They can run
// concurrently with one another, but each direction runs in order.
// Respect context cancellation. Do not call Send from Outbound.
type Processor[T Payload] struct {
	Inbound  func(context.Context, T) (T, error)
	Outbound func(context.Context, T) (T, error)
	// Close releases the processor once both directions have stopped.
	Close func()
}

// ErrProcessing is returned to the sender without exposing a hook's error.
var ErrProcessing = errors.New("realtime: message processing failed")

type processing[T Payload] struct {
	hooks   Processor[T]
	ctx     context.Context
	metrics *counters
}

func (s *sessionHandler[T]) prepareProcessor(ctx context.Context, c *connection[T]) bool {
	if s.opts.NewProcessor == nil {
		return true
	}
	p := &processing[T]{ctx: ctx, metrics: &s.counters}
	err := s.counters.invoke(func() error {
		var err error
		p.hooks, err = s.opts.NewProcessor(ctx, ConnectionInfo{ID: c.id, Transport: c.transport})
		return err
	})
	c.processor = p
	if err != nil || p.hooks.Inbound == nil || p.hooks.Outbound == nil {
		s.counters.processingFailures.Add(1)
		return false
	}
	return true
}

func (p *processing[T]) apply(ctx context.Context, hook func(context.Context, T) (T, error), msg T) (T, error) {
	var zero T
	var out T
	err := p.metrics.invoke(func() error {
		var err error
		out, err = hook(ctx, msg)
		return err
	})
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	if err != nil || !valid(out) {
		p.metrics.processingFailures.Add(1)
		return zero, ErrProcessing
	}
	return out, nil
}

// Scheduling and processing share the write budget. External sends must also
// stop processing when the connection's lifetime ends.
func (p *processing[T]) outbound(ctx context.Context, deadline time.Time, msg T) (T, error) {
	var zero T
	work, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	detach := context.AfterFunc(p.ctx, cancel)
	defer detach()
	if p.ctx.Err() != nil {
		return zero, ErrClosed
	}
	out, err := p.apply(work, p.hooks.Outbound, msg)
	if cause := work.Err(); cause != nil {
		return zero, cause
	}
	if !time.Now().Before(deadline) {
		return zero, context.DeadlineExceeded
	}
	return out, err
}

func (c *connection[T]) releaseProcessor() {
	if c.processor == nil {
		return
	}
	// The connection is closed. A previously admitted writer may still be
	// unwinding its callback. No subsequent writer can pass the ready check.
	c.writer <- struct{}{}
	p := c.processor
	c.processor = nil
	<-c.writer
	if p.hooks.Close != nil {
		_ = p.metrics.invoke(func() error { p.hooks.Close(); return nil })
	}
}

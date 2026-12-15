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

// MessageProcessor provides optional per-connection processing after framing
// and before application dispatch, and before framing an outgoing message.
// Both directions are required when a factory is configured. They can run
// concurrently with one another, but each direction runs in order.
// Respect context cancellation. Do not call Send from Outbound.
type MessageProcessor struct {
	Inbound  func(context.Context, string) (string, error)
	Outbound func(context.Context, string) (string, error)
	// Close releases the processor once both directions have stopped.
	Close func()
}

// ErrProcessing is returned to the sender without exposing a hook's error.
var ErrProcessing = errors.New("realtime: message processing failed")

type processing struct {
	hooks   MessageProcessor
	ctx     context.Context
	metrics *counters
}

func (s *Server) prepareProcessor(ctx context.Context, c *connection) bool {
	if s.opts.NewProcessor == nil {
		return true
	}
	p := &processing{ctx: ctx, metrics: &s.counters}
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

func (p *processing) apply(ctx context.Context, hook func(context.Context, string) (string, error), text string) (string, error) {
	var out string
	err := p.metrics.invoke(func() error {
		var err error
		out, err = hook(ctx, text)
		return err
	})
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil || !valid(out) {
		p.metrics.processingFailures.Add(1)
		return "", ErrProcessing
	}
	return out, nil
}

// Scheduling and processing share the write budget. External sends must also
// stop processing when the connection's lifetime ends.
func (p *processing) outbound(ctx context.Context, deadline time.Time, text string) (string, error) {
	work, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	detach := context.AfterFunc(p.ctx, cancel)
	defer detach()
	if p.ctx.Err() != nil {
		return "", ErrClosed
	}
	out, err := p.apply(work, p.hooks.Outbound, text)
	if cause := work.Err(); cause != nil {
		return "", cause
	}
	if !time.Now().Before(deadline) {
		return "", context.DeadlineExceeded
	}
	return out, err
}

func (c *connection) releaseProcessor() {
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

package realtime

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"time"
)

// The transport reader owns the deadline. Use the earliest applicable
// deadline and charge at most one counter, even during a fragmented message.
type readLimits struct {
	frame, idle time.Duration
	metrics     *counters
	deadline    time.Time
	counter     *atomic.Uint64
}

func (s *sessionHandler[T]) readLimits() *readLimits {
	r := &readLimits{frame: s.opts.FrameReadTimeout, idle: s.opts.IdleTimeout, metrics: &s.counters}
	if s.opts.FirstMessageTimeout > 0 {
		r.deadline = time.Now().Add(s.opts.FirstMessageTimeout)
		r.counter = &s.counters.firstTimeouts
	}
	return r
}

func (r *readLimits) beginFrame() time.Time {
	if frame := time.Now().Add(r.frame); r.deadline.IsZero() || frame.Before(r.deadline) {
		r.deadline, r.counter = frame, &r.metrics.frameTimeouts
	}
	return r.deadline
}

func (r *readLimits) finish(err *error) {
	if *err != nil {
		var timeout net.Error
		if r.counter != nil && errors.As(*err, &timeout) && timeout.Timeout() {
			r.counter.Add(1)
		}
		return
	}
	// A buffered read can complete without checking the socket deadline.
	now := time.Now()
	if !r.deadline.IsZero() && !now.Before(r.deadline) {
		r.counter.Add(1)
		*err = context.DeadlineExceeded
		return
	}
	r.deadline, r.counter = time.Time{}, nil
	if r.idle > 0 {
		r.deadline, r.counter = now.Add(r.idle), &r.metrics.idleTimeouts
	}
}

package realtime

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// RetryPolicy opts a dialer into bounded retries. The zero value dials once.
type RetryPolicy struct {
	// MaxAttempts includes the first call. Zero means one attempt.
	MaxAttempts int
	// InitialDelay is the first backoff ceiling (default 100ms).
	InitialDelay time.Duration
	// MaxDelay caps subsequent backoff ceilings (default 5s).
	MaxDelay time.Duration
	// ShouldRetry must explicitly approve a transient dial error. A nil
	// callback disables retries. Context cancellation and deadline errors
	// are always terminal, including wrapped errors.
	ShouldRetry func(error) bool
}

func (p *RetryPolicy) prepare() error {
	if p.MaxAttempts < 0 || p.InitialDelay < 0 || p.MaxDelay < 0 {
		return errors.New("realtime: negative retry limit or delay")
	}
	if p.MaxAttempts == 0 {
		p.MaxAttempts = 1
	}
	if p.MaxDelay == 0 {
		p.MaxDelay = 5 * time.Second
	}
	if p.InitialDelay == 0 {
		p.InitialDelay = min(100*time.Millisecond, p.MaxDelay)
	}
	if p.InitialDelay > p.MaxDelay {
		return errors.New("realtime: initial retry delay exceeds maximum")
	}
	return nil
}

// RetryDial makes sequential connection attempts under one context. Each delay
// is randomized between half and all of its ceiling. The ceiling doubles up
// to MaxDelay. The final dial error is returned when attempts are exhausted.
//
// Use dial only to establish a connection. Keep application writes outside
// the retry loop. Dial must honor ctx and clean up failed attempts. A successful
// result belongs to the caller even if cancellation races with success.
func RetryDial[T any](ctx context.Context, policy RetryPolicy, dial func(context.Context) (T, error)) (T, error) {
	var zero T
	if ctx == nil || dial == nil {
		return zero, errors.New("realtime: context and dialer required")
	}
	if err := policy.prepare(); err != nil {
		return zero, err
	}
	ceiling := policy.InitialDelay
	for remaining := policy.MaxAttempts; ; remaining-- {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		conn, err := dial(ctx)
		if err == nil {
			return conn, nil
		}
		if cause := ctx.Err(); cause != nil {
			return zero, cause
		}
		if remaining == 1 || policy.ShouldRetry == nil ||
			errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
			!policy.ShouldRetry(err) {
			return zero, err
		}

		timer := time.NewTimer(ceiling - rand.N(ceiling/2+1))
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, ctx.Err()
		case <-timer.C:
		}
		// Saturate before doubling to avoid overflowing time.Duration.
		ceiling += min(ceiling, policy.MaxDelay-ceiling)
	}
}

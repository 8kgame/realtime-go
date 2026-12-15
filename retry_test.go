package realtime_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/8kgame/realtime-go"
)

func TestRetryDialBackoffAndSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transient := errors.New("temporarily unavailable")
		policy := realtime.RetryPolicy{
			MaxAttempts:  6,
			InitialDelay: 10 * time.Millisecond,
			MaxDelay:     25 * time.Millisecond,
			ShouldRetry:  func(err error) bool { return errors.Is(err, transient) },
		}
		var attempts []time.Time
		got, err := realtime.RetryDial(t.Context(), policy, func(ctx context.Context) (string, error) {
			attempts = append(attempts, time.Now())
			if len(attempts) == 5 {
				return "connected", nil
			}
			return "", fmt.Errorf("dial: %w", transient)
		})
		if got != "connected" || err != nil || len(attempts) != 5 {
			t.Fatalf("result %q, error %v, attempts %d", got, err, len(attempts))
		}
		for i, ceiling := range []time.Duration{10, 20, 25, 25} {
			ceiling *= time.Millisecond
			elapsed := attempts[i+1].Sub(attempts[i])
			if elapsed < ceiling/2 || elapsed > ceiling {
				t.Fatalf("delay %d was %v, want [%v, %v]", i, elapsed, ceiling/2, ceiling)
			}
		}
	})
}

func TestRetryDialStopsAtLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		attempts := 0
		failures := []error{errors.New("first"), errors.New("last")}
		policy := realtime.RetryPolicy{MaxAttempts: 2, ShouldRetry: func(error) bool { return true }}
		got, err := realtime.RetryDial(t.Context(), policy, func(context.Context) (int, error) {
			attempts++
			return -1, failures[attempts-1]
		})
		if got != 0 || err != failures[1] || attempts != 2 {
			t.Fatalf("result %d, error %v, attempts %d", got, err, attempts)
		}
		if elapsed := time.Since(start); elapsed < 50*time.Millisecond || elapsed > 100*time.Millisecond {
			t.Fatalf("expected one default backoff, elapsed %v", elapsed)
		}
	})
}

func TestRetryDialTerminalFailures(t *testing.T) {
	denied := errors.New("denied")
	never := func(error) bool { return false }
	approve := func(error) bool { return true }
	for _, tc := range []struct {
		name    string
		policy  realtime.RetryPolicy
		failure error
	}{
		{"zero value", realtime.RetryPolicy{}, denied},
		{"no classifier", realtime.RetryPolicy{MaxAttempts: 3}, denied},
		{"no budget", realtime.RetryPolicy{ShouldRetry: approve}, denied},
		{"declined", realtime.RetryPolicy{MaxAttempts: 3, ShouldRetry: never}, denied},
		{"canceled", realtime.RetryPolicy{MaxAttempts: 3, ShouldRetry: approve}, fmt.Errorf("dial: %w", context.Canceled)},
		{"deadline", realtime.RetryPolicy{MaxAttempts: 3, ShouldRetry: approve}, fmt.Errorf("dial: %w", context.DeadlineExceeded)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			_, err := realtime.RetryDial(t.Context(), tc.policy, func(context.Context) (string, error) {
				calls++
				return "", tc.failure
			})
			if calls != 1 || err != tc.failure {
				t.Fatalf("attempts %d, error %v", calls, err)
			}
		})
	}
}

func TestRetryDialCancellation(t *testing.T) {
	for _, phase := range []string{"before", "dial", "wait", "deadline"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const budget = 10 * time.Millisecond
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), budget)
				defer cancel()
				wantErr, wantCalls, wantTime := context.Canceled, 1, budget
				switch phase {
				case "before":
					cancel()
					wantCalls, wantTime = 0, 0
				case "dial":
					wantTime = 0
				case "wait":
					wantTime = budget / 2
					time.AfterFunc(wantTime, cancel)
				case "deadline":
					wantErr = context.DeadlineExceeded
				}
				calls := 0
				policy := realtime.RetryPolicy{MaxAttempts: 3, ShouldRetry: func(error) bool { return true }}
				_, err := realtime.RetryDial(ctx, policy, func(attempt context.Context) (int, error) {
					calls++
					if phase == "dial" {
						cancel()
						return 0, attempt.Err()
					}
					return 0, errors.New("temporary")
				})
				if calls != wantCalls || !errors.Is(err, wantErr) || time.Since(start) != wantTime {
					t.Fatalf("attempts %d, error %v, elapsed %v", calls, err, time.Since(start))
				}
			})
		})
	}
}

func TestRetryDialInvalidPolicy(t *testing.T) {
	for _, policy := range []realtime.RetryPolicy{
		{MaxAttempts: -1}, {InitialDelay: -1}, {MaxDelay: -1}, {InitialDelay: time.Second, MaxDelay: time.Millisecond},
	} {
		_, err := realtime.RetryDial(t.Context(), policy, func(context.Context) (int, error) {
			t.Fatal("invalid policy reached dialer")
			return 0, nil
		})
		if err == nil {
			t.Fatalf("accepted invalid policy %+v", policy)
		}
	}
	if _, err := realtime.RetryDial[int](t.Context(), realtime.RetryPolicy{}, nil); err == nil {
		t.Fatal("accepted nil dialer")
	}
}

func TestRetryDialLargeDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const maximum = time.Duration(math.MaxInt64)
		policy := realtime.RetryPolicy{MaxAttempts: 3, InitialDelay: maximum/2 + 1, MaxDelay: maximum, ShouldRetry: func(error) bool { return true }}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		_, err := realtime.RetryDial(ctx, policy, func(context.Context) (int, error) {
			calls++
			if calls == 2 {
				time.AfterFunc(time.Second, cancel)
			}
			return 0, errors.New("temporary")
		})
		if calls != 2 || !errors.Is(err, context.Canceled) {
			t.Fatalf("backoff overflow: attempts %d, error %v", calls, err)
		}
	})
}

package realtime

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type blockedWire struct {
	memoryWire
	started chan struct{}
	stopped chan struct{}
}

func (w *blockedWire) write(_ string) error {
	close(w.started)
	<-w.stopped
	return ErrClosed
}
func (w *blockedWire) close() { close(w.stopped) }

func TestCancelInterruptsActiveWrite(t *testing.T) {
	w := &blockedWire{started: make(chan struct{}), stopped: make(chan struct{})}
	c := testConnection(w)
	defer c.close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- c.Send(ctx, "a") }()
	select {
	case <-w.started:
	case <-time.After(time.Second):
		t.Fatal("write not started")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("wrong result %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("write ignored cancellation")
	}
	if !errors.Is(c.Send(t.Context(), "b"), ErrClosed) {
		t.Fatal("partial stream reused")
	}
}

func testConnection(w wire[string]) *connection[string] {
	return newConnection(1, "quic", w, &Options{MaxPendingSends: 32, WriteTimeout: 10 * time.Second}, &counters{})
}

func TestWriterCapacityAndQueueBudget(t *testing.T) {
	w := &memoryWire{}
	c := testConnection(w)
	defer c.close()
	// Hold the writer to model a slow peer. Queue timeout must not invalidate
	// a message already being sent or leave a pending slot occupied.
	c.writer <- struct{}{}
	c.timeout = 25 * time.Millisecond
	if err := c.Send(t.Context(), "no"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queue timeout: %v", err)
	}
	<-c.writer
	if w.output.Len() != 0 || c.pending.Load() != 0 {
		t.Fatal("queued timeout leaked a write")
	}
	if err := c.Send(t.Context(), "yes"); err != nil {
		t.Fatal(err)
	}
	if got, err := (VarintCodec{}).ReadMessage(&w.output); err != nil || got != "yes" {
		t.Fatalf("stream broken: %q %v", got, err)
	}
}

func TestOverloadRejectsOnlyNewSend(t *testing.T) {
	w := &blockedWire{started: make(chan struct{}), stopped: make(chan struct{})}
	c := testConnection(w)
	c.maxPending = 1
	defer c.close()
	result := make(chan error, 1)
	go func() { result <- c.Send(t.Context(), "first") }()
	select {
	case <-w.started:
	case <-time.After(time.Second):
		t.Fatal("writer not running")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := c.Send(ctx, "second"); !errors.Is(err, ErrBackpressure) {
		t.Fatalf("unexpected rejection: %v", err)
	}
	if c.counters.backpressure.Load() != 1 || c.pending.Load() != 1 {
		t.Fatal("wrong accounting")
	}
	select {
	case <-c.done:
		t.Fatal("overload interrupted the writer")
	default:
	}
	c.close()
	select {
	case err := <-result:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("wrong writer result: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("close did not release writer")
	}
	if c.counters.writeFailures.Load() != 1 || c.pending.Load() != 0 {
		t.Fatal("failed write left a slot occupied")
	}
}

func TestCancelAfterSendCannotCloseNextMessage(t *testing.T) {
	w := &memoryWire{}
	c := testConnection(w)
	defer c.close()
	for i := 0; i < 100; i++ {
		ctx, cancel := context.WithCancel(t.Context())
		err := c.Send(ctx, "ok")
		cancel()
		if err != nil {
			t.Fatalf("iteration %d: %v", i, err)
		}
		if got, err := (VarintCodec{}).ReadMessage(&w.output); err != nil || got != "ok" {
			t.Fatalf("unexpected frame %q: %v", got, err)
		}
	}
}

type timeoutWire struct {
	memoryWire
	cancel context.CancelFunc
}

func (w *timeoutWire) write(string) error { return context.DeadlineExceeded }
func (w *timeoutWire) close()             { w.cancel() }

func TestWriteErrorSurvivesDisconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := testConnection(&timeoutWire{cancel: cancel})
	if err := c.Send(ctx, "slow"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost write failure when closing transport: %v", err)
	}
	if ctx.Err() == nil || c.counters.writeFailures.Load() != 1 {
		t.Fatal("failed writer not retired")
	}
}

func TestDrainRejectsQueuedSendBeforeWriterReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := testConnection(&memoryWire{})
		defer c.close()
		c.writer <- struct{}{}
		queued := make(chan error, 1)
		go func() { queued <- c.Send(t.Context(), "late") }()
		synctest.Wait()
		if c.pending.Load() != 1 {
			t.Fatal("send did not queue")
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go c.finishStream(ctx, io.NopCloser(strings.NewReader("")), time.Second)
		synctest.Wait()
		select {
		case err := <-queued:
			if err != ErrClosed || c.pending.Load() != 0 {
				t.Fatalf("unexpected queued send: %v", err)
			}
		default:
			t.Fatal("queued send still waiting during drain")
		}
		<-c.writer
	})
}

// The remote reader can finish and close the session after the last byte
// has been written but before Send regains control.
type completedWire struct {
	memoryWire
	cancel context.CancelFunc
}

func (w *completedWire) write(msg string) error {
	if err := w.memoryWire.write(msg); err != nil {
		return err
	}
	w.cancel()
	return nil
}

func TestCompletedWriteSurvivesConcurrentClose(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := &completedWire{cancel: cancel}
	c := testConnection(w)
	defer c.close()
	err := c.Send(ctx, "last")
	if got, readErr := (VarintCodec{}).ReadMessage(&w.output); readErr != nil || got != "last" {
		t.Fatalf("incomplete message %q: %v", got, readErr)
	}
	if err != nil || c.counters.sent.Load() != 1 || c.counters.writeFailures.Load() != 0 {
		t.Fatalf("fully written message counted as failure: %v", err)
	}
	if err := c.Send(t.Context(), "late"); !errors.Is(err, ErrClosed) {
		t.Fatalf("retired connection still usable: %v", err)
	}
}

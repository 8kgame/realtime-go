package realtime

import (
	"bytes"
	"testing"
	"testing/synctest"
	"time"
)

func TestBucketRefillAndBurst(t *testing.T) {
	b := newBucket(2, 3)
	start := time.Now()
	for i := range 3 {
		if !b.allow(start) {
			t.Fatalf("initial allowance ended at %d", i)
		}
	}
	if b.allow(start.Add(499*time.Millisecond)) || !b.allow(start.Add(500*time.Millisecond)) {
		t.Fatal("wrong refill interval")
	}
	later := start.Add(time.Hour)
	for range 3 {
		if !b.allow(later) {
			t.Fatal("burst did not refill")
		}
	}
	if b.allow(later) {
		t.Fatal("idle period increased burst size")
	}
}

func TestHTTPLogBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out bytes.Buffer
		w := &httpLogWriter{out: &out, quota: newBucket(1, 2)}
		for range 10 {
			if n, err := w.Write([]byte("a")); err != nil || n != 1 {
				t.Fatalf("write: %d %v", n, err)
			}
		}
		time.Sleep(time.Second)
		if _, err := w.Write([]byte("b")); err != nil || out.String() != "aab" {
			t.Fatalf("unexpected output: %q %v", out.String(), err)
		}
	})
}

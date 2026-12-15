package realtime

import (
	"bytes"
	"errors"
	"net"
	"syscall"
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

func TestDualEphemeralPortCollision(t *testing.T) {
	const addr = "127.0.0.1:0"
	for _, alwaysBusy := range []bool{false, true} {
		calls := 0
		var discarded []net.Listener
		listen := func(network, address string) (net.Listener, error) {
			calls++
			tcp, err := net.Listen(network, address)
			if err != nil || (!alwaysBusy && calls > 1) {
				return tcp, err
			}
			// Model an unrelated UDP socket holding the port TCP selected.
			occupied, err := net.ListenPacket("udp", tcp.Addr().String())
			if err == nil {
				t.Cleanup(func() { _ = occupied.Close() })
			} else if !errors.Is(err, syscall.EADDRINUSE) {
				_ = tcp.Close()
				return nil, err
			}
			discarded = append(discarded, tcp)
			return tcp, nil
		}
		tcp, udp, err := bindListeners(addr, WSS|QUIC, listen)
		if tcp != nil {
			defer tcp.Close()
		}
		if udp != nil {
			defer udp.Close()
		}
		if alwaysBusy {
			if !errors.Is(err, syscall.EADDRINUSE) || calls != 8 || tcp != nil || udp != nil {
				t.Fatalf("unexpected exhaustion after %d candidates: %v", calls, err)
			}
		} else if err != nil || calls < 2 || tcp == nil || udp == nil || tcp.Addr().String() != udp.LocalAddr().String() {
			t.Fatalf("dual bind failed after %d candidates: %v", calls, err)
		}
		for _, l := range discarded {
			if err := l.Close(); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("discarded TCP listener left open: %v", err)
			}
		}
	}
}

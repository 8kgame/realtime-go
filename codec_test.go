package realtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"
)

type memoryWire struct {
	bytes.Buffer
	output bytes.Buffer
}

func (w *memoryWire) read() (string, error)          { return VarintCodec{}.ReadMessage(w) }
func (w *memoryWire) write(text string) error        { return VarintCodec{}.WriteMessage(&w.output, text) }
func (*memoryWire) close()                           {}
func (*memoryWire) SetWriteDeadline(time.Time) error { return nil }

type shortWriter struct{}

func (shortWriter) Write(b []byte) (int, error) { return len(b) - 1, nil }

func TestCodecBoundaries(t *testing.T) {
	codec := VarintCodec{}
	var b bytes.Buffer
	for _, s := range []string{"", "hello", "日本語", strings.Repeat("a", MaxMessageBytes)} {
		if err := codec.WriteMessage(&b, s); err != nil {
			t.Fatal(err)
		}
		if got, err := codec.ReadMessage(&b); err != nil || got != s || b.Len() != 0 {
			t.Fatalf("bad round trip of %d bytes: %v", len(s), err)
		}
	}
	for _, s := range []string{"\xff", strings.Repeat("q", MaxMessageBytes+1)} {
		if !errors.Is(codec.WriteMessage(&b, s), ErrInvalidMessage) || b.Len() != 0 {
			t.Fatal("invalid data written")
		}
	}
	if !errors.Is(codec.WriteMessage(shortWriter{}, "hello"), io.ErrShortWrite) {
		t.Fatal("short write reported success")
	}
	for _, tc := range []struct {
		data []byte
		want error
	}{
		{nil, io.EOF},
		{[]byte{0x80}, io.ErrUnexpectedEOF},
		{[]byte{1}, io.ErrUnexpectedEOF},
		{[]byte{2, 'a'}, io.ErrUnexpectedEOF},
		{[]byte{1, 0xff}, ErrInvalidMessage},
		{binary.AppendUvarint(nil, MaxMessageBytes+1), ErrInvalidMessage},
	} {
		if _, err := codec.ReadMessage(bytes.NewReader(tc.data)); !errors.Is(err, tc.want) {
			t.Fatalf("got %v, want %v", err, tc.want)
		}
	}
}

func TestSendPreconditions(t *testing.T) {
	w := &memoryWire{}
	c := testConnection(w)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if !errors.Is(c.Send(ctx, "late"), context.Canceled) {
		t.Fatal("missed cancellation")
	}
	if !errors.Is(c.Send(t.Context(), strings.Repeat("x", MaxMessageBytes+1)), ErrInvalidMessage) {
		t.Fatal("accepted oversized message")
	}
	c.close()
	if !errors.Is(c.Send(t.Context(), "late"), ErrClosed) {
		t.Fatal("accepted send after close")
	}
	if w.output.Len() != 0 {
		t.Fatal("rejected send wrote data")
	}
}

func TestIndependentCodecStorage(t *testing.T) {
	type readerOnly struct{ io.Reader }
	for _, size := range []int{1, 127, 128, 1024, 1025, 8192, 8193, MaxMessageBytes} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			t.Parallel()
			codec := VarintCodec{}
			var wire bytes.Buffer
			original := strings.Repeat("v", size)
			if err := codec.WriteMessage(&wire, original); err != nil {
				t.Fatal(err)
			}
			got, err := codec.ReadMessage(readerOnly{&wire})
			if err != nil {
				t.Fatal(err)
			}
			if err := codec.WriteMessage(&wire, strings.Repeat("z", size)); err != nil {
				t.Fatal(err)
			}
			if got != original {
				t.Fatal("previous message changed after buffer reuse")
			}
		})
	}
}

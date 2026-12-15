package realtime

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"unicode/utf8"
)

// MaxMessageBytes limits a UTF-8 message on either transport, excluding framing.
const MaxMessageBytes = 64 << 10

// StreamCodec defines message boundaries on a reliable stream. Implementations
// must be safe for concurrent calls, consume exactly one message per read and
// bound allocations before reading a body. Never retain the reader or writer.
// Return io.ErrUnexpectedEOF for incomplete messages.
type StreamCodec interface {
	ReadMessage(io.Reader) (string, error)
	WriteMessage(io.Writer, string) error
}

// VarintCodec prefixes each UTF-8 string with its byte length as an unsigned
// base-128 varint. It is the default QUIC codec. It can also be used by clients.
type VarintCodec struct{}

// Borrow scratch space for a single operation. Clear the used region before
// returning it to a size-specific pool shared by all connections.
type scratch struct {
	pool *sync.Pool
	data []byte
}

var smallFrames, mediumFrames, largeFrames sync.Pool

func borrowFrame(size int) *scratch {
	pool, capacity := &smallFrames, 1024
	switch {
	case size > 8192:
		pool, capacity = &largeFrames, MaxMessageBytes
	case size > 1024:
		pool, capacity = &mediumFrames, 8192
	}
	if cached := pool.Get(); cached != nil {
		return cached.(*scratch)
	}
	return &scratch{pool: pool, data: make([]byte, capacity+binary.MaxVarintLen64)}
}

func (buf *scratch) release(used int) {
	clear(buf.data[:used])
	buf.pool.Put(buf)
}

type byteReader struct {
	io.Reader
	one [1]byte
}

func (r *byteReader) ReadByte() (byte, error) {
	_, err := io.ReadFull(r.Reader, r.one[:])
	return r.one[0], err
}

func valid(text string) bool {
	return len(text) <= MaxMessageBytes && utf8.ValidString(text)
}

func (VarintCodec) ReadMessage(r io.Reader) (string, error) {
	br, ok := r.(io.ByteReader)
	if !ok {
		br = &byteReader{Reader: r}
	}
	n, err := binary.ReadUvarint(br)
	if err != nil {
		return "", err
	}
	if n > MaxMessageBytes {
		return "", ErrInvalidMessage
	}
	if n == 0 {
		return "", nil
	}
	buf := borrowFrame(int(n))
	defer buf.release(int(n))
	data := buf.data[:n]
	if _, err = io.ReadFull(r, data); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return "", err
	}
	if !utf8.Valid(data) {
		return "", ErrInvalidMessage
	}
	return string(data), nil
}

func (VarintCodec) WriteMessage(w io.Writer, text string) error {
	if !valid(text) {
		return ErrInvalidMessage
	}
	frame := borrowFrame(len(text))
	buf := binary.AppendUvarint(frame.data[:0], uint64(len(text)))
	buf = append(buf, text...)
	defer frame.release(len(buf))
	n, err := w.Write(buf)
	if err == nil && n != len(buf) {
		return io.ErrShortWrite
	}
	return err
}

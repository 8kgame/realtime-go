package realtime

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"unicode/utf8"
)

// MaxMessageBytes limits a message on either transport, excluding framing.
const MaxMessageBytes = 64 << 10

// Payload is the per-listener message type.
type Payload interface{ string | []byte }

// StreamCodec frames UTF-8 text on a reliable stream.
type StreamCodec = Codec[string]

// BinaryStreamCodec frames bytes on a reliable stream. ReadMessage transfers
// ownership of the result. WriteMessage may not modify or retain its input.
type BinaryStreamCodec = Codec[[]byte]

// Codec defines message boundaries on a reliable stream. Implementations
// must be safe for concurrent calls, consume exactly one message per read and
// bound allocations before reading a body. Never retain the reader or writer.
// Return io.ErrUnexpectedEOF for incomplete messages.
type Codec[T Payload] interface {
	ReadMessage(io.Reader) (T, error)
	WriteMessage(io.Writer, T) error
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

func valid[T Payload](msg T) bool {
	text, isText := any(msg).(string)
	return len(msg) <= MaxMessageBytes && (!isText || utf8.ValidString(text))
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
	return writeFrame(w, text)
}

// BinaryVarintCodec prefixes an arbitrary payload with its byte length as a
// minimal unsigned base-128 varint. It is the default codec for ListenBinary.
type BinaryVarintCodec struct{}

func (BinaryVarintCodec) ReadMessage(r io.Reader) ([]byte, error) {
	br, ok := r.(io.ByteReader)
	if !ok {
		br = &byteReader{Reader: r}
	}
	n := 0
	for shift := 0; ; shift += 7 {
		b, err := br.ReadByte()
		if err != nil {
			if shift != 0 && errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
		n |= int(b&0x7f) << shift
		if n > MaxMessageBytes || (shift != 0 && b == 0) {
			return nil, ErrInvalidMessage
		}
		if b < 0x80 {
			break
		}
		if 1<<(shift+7) > MaxMessageBytes {
			return nil, ErrInvalidMessage
		}
	}
	data := make([]byte, n)
	if _, err := io.ReadFull(r, data); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return data, nil
}

func (BinaryVarintCodec) WriteMessage(w io.Writer, data []byte) error {
	return writeFrame(w, data)
}

func writeFrame[T Payload](w io.Writer, msg T) error {
	if !valid(msg) {
		return ErrInvalidMessage
	}
	frame := borrowFrame(len(msg))
	buf := binary.AppendUvarint(frame.data[:0], uint64(len(msg)))
	buf = append(buf, msg...)
	defer frame.release(len(buf))
	n, err := w.Write(buf)
	if err == nil && n != len(buf) {
		return io.ErrShortWrite
	}
	return err
}

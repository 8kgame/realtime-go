package realtime

import (
	"encoding/binary"
	"errors"
	"io"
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

type byteReader struct{ io.Reader }

func (r byteReader) ReadByte() (byte, error) {
	var one [1]byte
	_, err := io.ReadFull(r.Reader, one[:])
	return one[0], err
}

func valid(text string) bool {
	return len(text) <= MaxMessageBytes && utf8.ValidString(text)
}

func (VarintCodec) ReadMessage(r io.Reader) (string, error) {
	n, err := binary.ReadUvarint(byteReader{r})
	if err != nil {
		return "", err
	}
	if n > MaxMessageBytes {
		return "", ErrInvalidMessage
	}
	data := make([]byte, int(n))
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
	buf := make([]byte, 0, binary.MaxVarintLen64+len(text))
	buf = binary.AppendUvarint(buf, uint64(len(text)))
	buf = append(buf, text...)
	n, err := w.Write(buf)
	if err == nil && n != len(buf) {
		return io.ErrShortWrite
	}
	return err
}

package realtime

import (
	"bufio"
	"net"
	"net/http"

	"github.com/gorilla/websocket"
)

// NextReader returns only after parsing the entire WebSocket header. Observe
// the first byte below the parser so even a partial header has a deadline.
// The HTTP server and Upgrader share the hijacked buffer. Never consume or
// decode bytes here. Only the single WebSocket reader updates this state.
type upgradeWriter struct {
	http.ResponseWriter
	input *wsInput
}

func (w *upgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	w.input = &wsInput{Conn: c, buffered: rw.Reader}
	return w.input, rw, nil
}

type wsInput struct {
	net.Conn
	buffered           *bufio.Reader
	reads              *readLimits
	between            readLimits
	waiting, inMessage bool
}

func (i *wsInput) Read(p []byte) (int, error) {
	n, err := i.Conn.Read(p)
	if n > 0 && i.waiting {
		i.waiting = false
		if e := i.SetReadDeadline(i.reads.beginFrame()); e != nil {
			return 0, e
		}
	}
	return n, err
}

func (i *wsInput) awaitHeader() error {
	*i.reads = i.between
	i.waiting = i.buffered.Buffered() == 0
	if !i.waiting {
		// A prior read may already have buffered the next frame.
		return i.SetReadDeadline(i.reads.beginFrame())
	}
	return i.SetReadDeadline(i.reads.deadline)
}

// A complete control frame can end the frame timer only between messages.
// Neither control frames nor continuation frames renew a message deadline.
func (i *wsInput) control(handler func(string) error) func(string) error {
	return func(data string) error {
		if err := handler(data); err != nil {
			return err
		}
		if i.inMessage {
			return nil
		}
		return i.awaitHeader()
	}
}

func (i *wsInput) watch(c *websocket.Conn, reads *readLimits) {
	i.reads = reads
	c.SetPingHandler(i.control(c.PingHandler()))
	c.SetPongHandler(i.control(c.PongHandler()))
}

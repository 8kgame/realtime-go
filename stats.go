package realtime

import (
	"errors"
	"sync/atomic"
)

// Stats is a per-server snapshot. ActiveConnections excludes pending and
// rejected peers. Other fields are cumulative across both listeners.
type Stats struct {
	ActiveConnections  int64
	MessagesReceived   uint64
	MessagesSent       uint64
	StreamOpenTimeouts uint64
	FrameReadTimeouts  uint64
	Backpressure       uint64
	WriteFailures      uint64
	CallbackPanics     uint64
}

type counters struct {
	active                              atomic.Int64
	received, sent                      atomic.Uint64
	openTimeouts, frameTimeouts         atomic.Uint64
	backpressure, writeFailures, panics atomic.Uint64
}

// Stats reads independent counters without traversing the active connections.
func (s *Server) Stats() Stats {
	m := &s.counters
	return Stats{
		ActiveConnections:  m.active.Load(),
		MessagesReceived:   m.received.Load(),
		MessagesSent:       m.sent.Load(),
		StreamOpenTimeouts: m.openTimeouts.Load(),
		FrameReadTimeouts:  m.frameTimeouts.Load(),
		Backpressure:       m.backpressure.Load(),
		WriteFailures:      m.writeFailures.Load(),
		CallbackPanics:     m.panics.Load(),
	}
}

func (s *Server) invoke(f func() error) (err error) {
	defer func() {
		if recover() != nil {
			s.counters.panics.Add(1)
			err = errors.New("realtime: callback panic")
		}
	}()
	return f()
}

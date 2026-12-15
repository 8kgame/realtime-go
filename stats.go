package realtime

import (
	"errors"
	"sync/atomic"
)

// Stats is a per-server snapshot. ActiveConnections excludes pending and
// rejected peers. PendingHandshakes counts pre-admission connections when
// handshake controls are enabled. Other fields are cumulative across listeners.
type Stats struct {
	ActiveConnections    int64
	PendingHandshakes    int64
	HandshakeRejections  uint64
	FirstMessageTimeouts uint64
	IdleTimeouts         uint64
	RateLimitRejections  uint64
	MessagesReceived     uint64
	MessagesSent         uint64
	StreamOpenTimeouts   uint64
	FrameReadTimeouts    uint64
	Backpressure         uint64
	WriteFailures        uint64
	CallbackPanics       uint64
	ProcessingFailures   uint64
	CapacityRejections   uint64
}

type counters struct {
	active, pendingHandshakes                atomic.Int64
	handshakeRejections, rateLimitRejections atomic.Uint64
	firstTimeouts, idleTimeouts              atomic.Uint64
	processingFailures, capacityRejections   atomic.Uint64
	received, sent                           atomic.Uint64
	openTimeouts, frameTimeouts              atomic.Uint64
	backpressure, writeFailures, panics      atomic.Uint64
}

// Stats reads independent counters without traversing the active connections.
func (s *Server) Stats() Stats {
	m := &s.counters
	return Stats{
		ActiveConnections:    m.active.Load(),
		PendingHandshakes:    m.pendingHandshakes.Load(),
		HandshakeRejections:  m.handshakeRejections.Load(),
		FirstMessageTimeouts: m.firstTimeouts.Load(),
		IdleTimeouts:         m.idleTimeouts.Load(),
		RateLimitRejections:  m.rateLimitRejections.Load(),
		MessagesReceived:     m.received.Load(),
		MessagesSent:         m.sent.Load(),
		StreamOpenTimeouts:   m.openTimeouts.Load(),
		FrameReadTimeouts:    m.frameTimeouts.Load(),
		Backpressure:         m.backpressure.Load(),
		WriteFailures:        m.writeFailures.Load(),
		CallbackPanics:       m.panics.Load(),
		ProcessingFailures:   m.processingFailures.Load(),
		CapacityRejections:   m.capacityRejections.Load(),
	}
}

func (m *counters) invoke(f func() error) (err error) {
	defer func() {
		if recover() != nil {
			m.panics.Add(1)
			err = errors.New("realtime: callback panic")
		}
	}()
	return f()
}

// Package realtime serves ordered text messages over QUIC and secure WebSockets.
// Both transports share one callback API and can run independently.
package realtime

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/url"
	"path"
	"time"
)

// Transport is a bit mask of listeners to start.
type Transport uint8

const (
	// QUIC starts a UDP listener for reliable bidirectional streams.
	QUIC Transport = 1 << iota
	// WSS starts an HTTPS listener for WebSocket connections.
	WSS
)

// DefaultProtocol is the application protocol for the built-in QUIC codec.
const DefaultProtocol = "realtime-go/1"

// Config defines the endpoints. A zero Transports value selects both.
// Certificate must remain valid and unchanged for the lifetime of the server.
type Config struct {
	Addr        string
	Certificate tls.Certificate
	Transports  Transport
	// WebSocketPath is an exact URL path. The default is /ws.
	WebSocketPath string
	// QUICProtocol selects the application protocol. Set a unique name
	// together with a custom Codec so incompatible peers cannot negotiate it.
	QUICProtocol string
	Codec        StreamCodec
}

// Options configures callbacks and per-connection resource limits. Callbacks
// run in order on a single connection and concurrently across connections.
// Return an error to close the current connection. Respect context cancellation.
type Options struct {
	// NewProcessor runs once before OnConnect. A nil factory leaves text
	// unchanged. An error or incomplete pair rejects the connection.
	NewProcessor func(context.Context, ConnectionInfo) (MessageProcessor, error)
	// RequireProcessor rejects startup if NewProcessor is missing.
	RequireProcessor bool
	// MaxConnections bounds simultaneous sessions across both listeners.
	// Pending streams and upgrades count toward the limit. Zero is unlimited.
	MaxConnections int
	// OnConnect may reject a peer before the first message.
	OnConnect func(context.Context, Connection) error
	// OnMessage is required.
	OnMessage func(context.Context, Connection, string) error
	// OnDisconnect runs once per admitted connection. Keep it short.
	OnDisconnect func(Connection)
	// Fallback handles HTTP requests outside WebSocketPath. Defaults to 404.
	Fallback http.Handler
	// MaxPendingSends counts the active writer and all waiters (default 32).
	MaxPendingSends int32
	// WriteTimeout includes queueing time (default 10s).
	WriteTimeout time.Duration
	// StreamOpenTimeout bounds the wait for a QUIC stream (default 10s).
	StreamOpenTimeout time.Duration
	// FrameReadTimeout begins when a QUIC message starts (default 10s).
	FrameReadTimeout time.Duration
	// DrainTimeout bounds final delivery after a QUIC peer's FIN (default 3s).
	DrainTimeout time.Duration
}

func (c *Config) prepare() error {
	if c.Transports == 0 {
		c.Transports = QUIC | WSS
	}
	if c.Transports & ^(QUIC|WSS) != 0 {
		return errors.New("realtime: unknown transport")
	}
	if c.Addr == "" || len(c.Certificate.Certificate) == 0 || c.Certificate.PrivateKey == nil {
		return errors.New("realtime: address and certificate required")
	}
	if c.Transports&WSS != 0 {
		if c.WebSocketPath == "" {
			c.WebSocketPath = "/ws"
		}
		p := c.WebSocketPath
		u, err := url.ParseRequestURI(p)
		if err != nil || p[0] != '/' || u.Path != p || path.Clean(p) != p {
			return errors.New("realtime: expected a clean absolute WebSocket path")
		}
	}
	if c.Transports&QUIC != 0 {
		if c.Codec != nil && (c.QUICProtocol == "" || c.QUICProtocol == DefaultProtocol) {
			return errors.New("realtime: custom codec needs its own protocol")
		}
		if len(c.QUICProtocol) > 255 {
			return errors.New("realtime: protocol name too long")
		}
		if c.QUICProtocol == "" {
			c.QUICProtocol = DefaultProtocol
		}
		if c.Codec == nil {
			c.Codec = VarintCodec{}
		}
	}
	return nil
}

func (o *Options) prepare() error {
	if o.RequireProcessor && o.NewProcessor == nil {
		return errors.New("realtime: required message processor is missing")
	}
	if o.OnMessage == nil {
		return errors.New("realtime: OnMessage required")
	}
	if o.MaxConnections < 0 || o.MaxPendingSends < 0 || o.WriteTimeout < 0 || o.FrameReadTimeout < 0 || o.StreamOpenTimeout < 0 || o.DrainTimeout < 0 {
		return errors.New("realtime: negative capacity or timeout")
	}
	if o.MaxPendingSends == 0 {
		o.MaxPendingSends = 32
	}
	if o.WriteTimeout == 0 {
		o.WriteTimeout = 10 * time.Second
	}
	if o.FrameReadTimeout == 0 {
		o.FrameReadTimeout = 10 * time.Second
	}
	if o.StreamOpenTimeout == 0 {
		o.StreamOpenTimeout = 10 * time.Second
	}
	if o.DrainTimeout == 0 {
		o.DrainTimeout = 3 * time.Second
	}
	if o.Fallback == nil {
		o.Fallback = http.NotFoundHandler()
	}
	return nil
}

package realtime

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"github.com/quic-go/quic-go"
)

// Server owns its listeners and the connections admitted by Serve.
type Server struct {
	addr             string
	path             string
	dispatch         sessionDispatcher
	maxConnections   int
	handshakeTimeout time.Duration
	handshakes       *handshakeGate
	tcp              net.Listener
	udp              *quic.Listener
	transport        *quic.Transport
	next             atomic.Uint64
	counters         counters

	mu       sync.Mutex
	cancel   context.CancelFunc
	closing  bool
	sessions sync.WaitGroup
	reserved int
}

// The shared server owns admission and shutdown. Only the transport entry
// points need the concrete message type.
type sessionDispatcher interface {
	handler(context.Context) http.Handler
	openStream(context.Context, *quic.Conn)
}

type sessionHandler[T Payload] struct {
	*Server
	opts  SessionOptions[T]
	codec Codec[T]
}

// Listen reserves the requested sockets for UTF-8 text. Both transports share
// a port, even with port zero. If either bind fails the other is rolled back.
// Call Serve once, or Close to release an unused server.
func Listen(cfg Config, configure ...func(*Options)) (*Server, error) {
	return listen(cfg, cfg.Codec, VarintCodec{}, configure)
}

// ListenBinary serves arbitrary byte slices. WSS requires binary messages.
// QUIC defaults to DefaultBinaryProtocol and BinaryVarintCodec. As with
// Listen, call Serve once or release the reserved sockets with Close.
func ListenBinary(cfg Config, configure ...func(*BinaryOptions)) (*Server, error) {
	return listen(cfg, nil, BinaryVarintCodec{}, configure)
}

// ListenBinaryWithCodec uses custom QUIC framing. Supply a distinct QUICProtocol
// and leave Config.Codec unset. WSS still serves binary WebSocket messages.
func ListenBinaryWithCodec(cfg Config, codec BinaryStreamCodec, configure ...func(*BinaryOptions)) (*Server, error) {
	if codec == nil {
		return nil, errors.New("realtime: missing binary codec")
	}
	return listen(cfg, codec, nil, configure)
}

func listen[T Payload](cfg Config, codec, defaultCodec Codec[T], configure []func(*SessionOptions[T])) (*Server, error) {
	var zero T
	_, binary := any(zero).([]byte)
	if err := cfg.prepare(binary, codec != nil); err != nil {
		return nil, err
	}
	if codec == nil {
		codec = defaultCodec
	}
	var opts SessionOptions[T]
	for _, apply := range configure {
		if apply != nil {
			apply(&opts)
		}
	}
	controlHandshakes := opts.MaxPendingHandshakes > 0 || opts.HandshakesPerSecond > 0 ||
		opts.AllowHandshake != nil || opts.HandshakeTimeout != 0
	if err := opts.prepare(); err != nil {
		return nil, err
	}
	s := &Server{
		addr: cfg.Addr, path: cfg.WebSocketPath, maxConnections: opts.MaxConnections,
		handshakeTimeout: opts.HandshakeTimeout,
	}
	if controlHandshakes {
		s.handshakes = &handshakeGate{
			limit: int64(opts.MaxPendingHandshakes), filter: opts.AllowHandshake,
			quota: newBucket(opts.HandshakesPerSecond, opts.HandshakeBurst), metrics: &s.counters,
		}
	}
	s.dispatch = &sessionHandler[T]{Server: s, opts: opts, codec: codec}
	tc := &tls.Config{Certificates: []tls.Certificate{cfg.Certificate}}
	tcp, packet, err := bindListeners(cfg.Addr, cfg.Transports, net.Listen)
	if err != nil {
		return nil, err
	}
	if tcp != nil {
		if s.handshakes != nil {
			tcp = handshakeListener{Listener: tcp, gate: s.handshakes}
		}
		s.tcp = tls.NewListener(tcp, tc)
		s.addr = tcp.Addr().String()
	}
	if packet != nil {
		qc := tc.Clone()
		qc.NextProtos = []string{cfg.QUICProtocol}
		if err := s.listenQUIC(qc, packet); err != nil {
			return nil, errors.Join(err, s.release())
		}
	}
	return s, nil
}

// TCP and UDP allocate ephemeral ports independently. Keep the first
// listener reserved until we acquire the matching port on the other network.
// Only an explicitly ephemeral address allows trying another candidate.
func bindListeners(addr string, modes Transport, listen func(string, string) (net.Listener, error)) (net.Listener, net.PacketConn, error) {
	if modes&WSS == 0 {
		packet, err := net.ListenPacket("udp", addr)
		return nil, packet, err
	}
	_, port, _ := net.SplitHostPort(addr)
	for attempt := 1; ; attempt++ {
		tcp, err := listen("tcp", addr)
		if err != nil || modes&QUIC == 0 {
			return tcp, nil, err
		}
		packet, err := net.ListenPacket("udp", tcp.Addr().String())
		if err == nil {
			return tcp, packet, nil
		}
		closeErr := tcp.Close()
		if closeErr != nil || port != "0" || attempt >= 8 || !errors.Is(err, syscall.EADDRINUSE) {
			return nil, nil, errors.Join(err, closeErr)
		}
	}
}

func (s *Server) listenQUIC(tc *tls.Config, packet net.PacketConn) error {
	s.addr = packet.LocalAddr().String()
	s.transport = &quic.Transport{Conn: packet}
	if h := s.handshakes; h != nil {
		s.transport.ConnContext = h.quicContext
		if h.limit > 0 {
			// Request address validation only near the pending limit.
			s.transport.VerifySourceAddress = func(net.Addr) bool {
				return h.metrics.pendingHandshakes.Load() >= h.limit-h.limit/4
			}
		}
	}
	// Keep the single stream's credit until the connection closes, including
	// the period in which the peer is reading a final reply.
	var err error
	s.udp, err = s.transport.Listen(tc, &quic.Config{
		HandshakeIdleTimeout:       s.handshakeTimeout,
		MaxIncomingStreams:         1,
		MaxIncomingUniStreams:      -1,
		RequireStreamCreditRelease: true,
		MaxIdleTimeout:             time.Minute,
	})
	return err
}

// Addr reports the bound host and port, including an allocated ephemeral port.
func (s *Server) Addr() string { return s.addr }

// Close releases an unused server or requests shutdown of a running one.
// Wait for Serve to return before reusing its sockets.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.closing = true
	cancel := s.cancel
	s.mu.Unlock()
	if cancel == nil {
		return s.release()
	}
	cancel()
	return nil
}

func (s *Server) release() error {
	return errors.Join(s.stopListeners(), s.releaseTransport())
}

func (s *Server) stopListeners() error {
	var err error
	if s.udp != nil {
		err = s.udp.Close()
	}
	if s.tcp != nil {
		if e := s.tcp.Close(); e != nil && !errors.Is(e, net.ErrClosed) {
			err = errors.Join(err, e)
		}
	}
	return err
}

func (s *Server) releaseTransport() error {
	// A Transport does not own the PacketConn supplied to it.
	if s.transport != nil {
		return errors.Join(s.transport.Close(), s.transport.Conn.Close())
	}
	return nil
}

// Serve runs until cancellation, Close or a listener failure. It waits for all
// session callbacks, including those of upgraded WebSockets, before returning.
func (s *Server) Serve(parent context.Context) error {
	s.mu.Lock()
	if s.closing || s.cancel != nil {
		s.mu.Unlock()
		return errors.New("realtime: server already started or closed")
	}
	ctx, cancel := context.WithCancel(parent)
	s.cancel = cancel
	s.mu.Unlock()
	defer cancel()
	exits := make(chan error, 2)
	count := 0
	var hs *http.Server
	if s.tcp != nil {
		hs = &http.Server{
			Handler:           s.dispatch.handler(ctx),
			ReadHeaderTimeout: s.handshakeTimeout,
			BaseContext:       func(net.Listener) context.Context { return ctx },
		}
		if s.handshakes != nil {
			// Include fallback requests, rejected upgrades and unread bodies
			// drained by net/http after the handler returns.
			hs.ConnState = finishUpgrade
			hs.ReadTimeout = s.handshakeTimeout
			hs.WriteTimeout = s.handshakeTimeout
			hs.IdleTimeout = s.handshakeTimeout
			hs.ErrorLog = boundedHTTPLog()
		}
		count++
		go func() { exits <- hs.Serve(s.tcp) }()
	}
	if s.udp != nil {
		count++
		go func() { exits <- s.accept(ctx) }()
	}
	var failure error
	select {
	case <-ctx.Done():
	case err := <-exits:
		count--
		if ctx.Err() == nil {
			failure = err
		}
	}
	// Stop admission before waiting. HTTP servers no longer own upgraded
	// sockets and may return while a handler is still running.
	_ = s.Close()
	stopErr := s.stopListeners()
	if hs != nil {
		_ = hs.Close()
	}
	for range count {
		<-exits
	}
	s.sessions.Wait()
	return errors.Join(failure, stopErr, s.releaseTransport())
}

func (s *Server) admit() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	if s.maxConnections > 0 && s.reserved >= s.maxConnections {
		s.counters.capacityRejections.Add(1)
		return false
	}
	s.reserved++
	s.sessions.Add(1)
	return true
}

func (s *Server) leave() {
	s.mu.Lock()
	s.reserved--
	s.mu.Unlock()
	s.sessions.Done()
}

func (s *sessionHandler[T]) handler(ctx context.Context) http.Handler {
	upgrader := websocket.Upgrader{HandshakeTimeout: s.opts.HandshakeTimeout}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != s.path {
			s.opts.Fallback.ServeHTTP(w, r)
			return
		}
		if !s.admit() {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		defer s.leave()
		upgrade := &upgradeWriter{ResponseWriter: w}
		c, err := upgrader.Upgrade(upgrade, r, nil)
		if err != nil {
			return
		}
		c.SetReadLimit(MaxMessageBytes)
		upgrade.input.watch(c, s.readLimits())
		s.handle(ctx, "wss", wsWire[T]{Conn: c, controlTimeout: min(s.opts.WriteTimeout, time.Second), input: upgrade.input})
	})
}

func (s *Server) accept(ctx context.Context) error {
	for {
		conn, err := s.udp.Accept(ctx)
		if err != nil {
			return err
		}
		if s.handshakes != nil {
			s.handshakes.accepted(conn.Context())
		}
		if !s.admit() {
			_ = conn.CloseWithError(0, "")
			// Capacity is shared across listeners. Reject only this peer.
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		go s.dispatch.openStream(ctx, conn)
	}
}

func (s *sessionHandler[T]) openStream(ctx context.Context, conn *quic.Conn) {
	defer s.leave()
	reads := s.readLimits()
	deadline, counter := time.Now().Add(s.opts.StreamOpenTimeout), &s.counters.openTimeouts
	if !reads.deadline.IsZero() && reads.deadline.Before(deadline) {
		deadline, counter = reads.deadline, reads.counter
	}
	opening, stop := context.WithDeadline(ctx, deadline)
	stream, err := conn.AcceptStream(opening)
	stop()
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			counter.Add(1)
		}
		_ = conn.CloseWithError(0, "")
		return
	}
	s.handle(ctx, "quic", quicWire[T]{Stream: stream, conn: conn, codec: s.codec, reads: reads})
}

func (s *sessionHandler[T]) handle(parent context.Context, transport string, w wire[T]) {
	ctx, cancel := context.WithCancel(parent)
	c := newConnection(s.next.Add(1), transport, w, &s.opts, &s.counters)
	c.cancel = cancel
	if q, ok := w.(quicWire[T]); ok {
		detach := context.AfterFunc(q.conn.Context(), cancel)
		defer detach()
		// A remote stop ends this stream, but a local FIN must allow draining.
		unwatch := context.AfterFunc(q.Stream.Context(), func() {
			if !errors.Is(context.Cause(q.Stream.Context()), quic.ErrStreamClosed) {
				cancel()
			}
		})
		defer unwatch()
	}
	stop := context.AfterFunc(ctx, c.close)
	read := w.read
	var readerDone <-chan struct{}
	if ws, ok := w.(wsWire[T]); ok {
		read, readerDone = ws.watch(ctx, cancel)
	}
	accepted := false
	defer func() {
		stop()
		cancel()
		c.close()
		if readerDone != nil {
			<-readerDone
		}
		c.releaseProcessor()
		if accepted {
			s.counters.active.Add(-1)
			if s.opts.OnDisconnect != nil {
				_ = s.counters.invoke(func() error { s.opts.OnDisconnect(c); return nil })
			}
		}
	}()
	if ctx.Err() != nil || !s.prepareProcessor(ctx, c) {
		return
	}
	if ctx.Err() != nil {
		return
	}
	if s.opts.OnConnect != nil && s.counters.invoke(func() error { return s.opts.OnConnect(ctx, c) }) != nil {
		return
	}
	accepted = true
	s.counters.active.Add(1)
	quota := newBucket(s.opts.MessagesPerSecond, s.opts.MessageBurst)
	for ctx.Err() == nil {
		msg, err := read()
		if err != nil {
			if q, ok := w.(quicWire[T]); ok && ctx.Err() == nil {
				switch {
				case err == io.EOF:
					c.finishStream(ctx, q.Stream, s.opts.DrainTimeout)
				case errors.Is(err, ErrInvalidMessage), errors.Is(err, io.ErrUnexpectedEOF):
					c.invalidMessage()
				}
			}
			return
		}
		if ctx.Err() != nil {
			return
		}
		if quota.rate > 0 && !quota.allow(time.Now()) {
			s.counters.rateLimitRejections.Add(1)
			c.rejectMessage(QUICRateLimitCode)
			return
		}
		if p := c.processor; p != nil {
			msg, err = p.apply(ctx, p.hooks.Inbound, msg)
			if err != nil || ctx.Err() != nil {
				return
			}
		}
		s.counters.received.Add(1)
		if s.counters.invoke(func() error {
			err := s.opts.OnMessage(ctx, c, msg)
			if errors.Is(err, ErrInvalidMessage) {
				c.invalidMessage()
			}
			return err
		}) != nil {
			return
		}
	}
}

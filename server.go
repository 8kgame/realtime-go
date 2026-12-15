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
	"time"

	"github.com/gorilla/websocket"
	"github.com/quic-go/quic-go"
)

// Server owns its listeners and the connections admitted by Serve.
type Server struct {
	addr           string
	path           string
	dispatch       sessionDispatcher
	maxConnections int
	tcp            net.Listener
	udp            *quic.Listener
	transport      *quic.Transport
	next           atomic.Uint64
	counters       counters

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
	if err := opts.prepare(); err != nil {
		return nil, err
	}
	s := &Server{addr: cfg.Addr, path: cfg.WebSocketPath, maxConnections: opts.MaxConnections}
	s.dispatch = &sessionHandler[T]{Server: s, opts: opts, codec: codec}
	tc := &tls.Config{Certificates: []tls.Certificate{cfg.Certificate}}
	if cfg.Transports&WSS != 0 {
		tcp, err := net.Listen("tcp", cfg.Addr)
		if err != nil {
			return nil, err
		}
		s.tcp = tls.NewListener(tcp, tc)
		s.addr = tcp.Addr().String()
	}
	if cfg.Transports&QUIC != 0 {
		qc := tc.Clone()
		qc.NextProtos = []string{cfg.QUICProtocol}
		if err := s.listenQUIC(qc); err != nil {
			return nil, errors.Join(err, s.release())
		}
	}
	return s, nil
}

func (s *Server) listenQUIC(tc *tls.Config) error {
	packet, err := net.ListenPacket("udp", s.addr)
	if err != nil {
		return err
	}
	s.addr = packet.LocalAddr().String()
	s.transport = &quic.Transport{Conn: packet}
	// Keep the single stream's credit until the connection closes, including
	// the period in which the peer is reading a final reply.
	s.udp, err = s.transport.Listen(tc, &quic.Config{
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
			ReadHeaderTimeout: 5 * time.Second,
			BaseContext:       func(net.Listener) context.Context { return ctx },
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
	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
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
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c.SetReadLimit(MaxMessageBytes)
		s.handle(ctx, "wss", wsWire[T]{Conn: c, controlTimeout: min(s.opts.WriteTimeout, time.Second)})
	})
}

func (s *Server) accept(ctx context.Context) error {
	for {
		conn, err := s.udp.Accept(ctx)
		if err != nil {
			return err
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
	opening, stop := context.WithTimeout(ctx, s.opts.StreamOpenTimeout)
	stream, err := conn.AcceptStream(opening)
	stop()
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			s.counters.openTimeouts.Add(1)
		}
		_ = conn.CloseWithError(0, "")
		return
	}
	s.handle(ctx, "quic", quicWire[T]{Stream: stream, conn: conn, codec: s.codec, frameTimeout: s.opts.FrameReadTimeout})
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
			if !c.draining.Load() {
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
	for ctx.Err() == nil {
		msg, err := read()
		if err != nil {
			if q, ok := w.(quicWire[T]); ok && ctx.Err() == nil {
				if err == io.EOF {
					c.finishStream(ctx, q.Stream, s.opts.DrainTimeout)
				}
				if errors.Is(err, errFrameTimeout) {
					s.counters.frameTimeouts.Add(1)
				}
			}
			return
		}
		if ctx.Err() != nil {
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
			if err != nil {
				if ws, ok := w.(wsWire[T]); ok && ws.messageType() == websocket.BinaryMessage && errors.Is(err, ErrInvalidMessage) {
					ws.sendClose(websocket.CloseInvalidFramePayloadData)
				}
			}
			return err
		}) != nil {
			return
		}
	}
}

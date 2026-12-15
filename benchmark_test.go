package realtime_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/8kgame/realtime-go"
	"github.com/gorilla/websocket"
	"github.com/quic-go/quic-go"
)

// Reuse the backing storage for one message. Prepare an independent reference
// frame and check the final payload outside the timed loop.
func BenchmarkVarintCodec(b *testing.B) {
	codec := realtime.VarintCodec{}
	for _, size := range []int{64, 1024, realtime.MaxMessageBytes} {
		text := strings.Repeat("a", size)
		frame := append(binary.AppendUvarint(nil, uint64(size)), text...)
		b.Run(fmt.Sprintf("Read/%d", size), func(b *testing.B) {
			var in bytes.Reader
			var got string
			var err error
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				in.Reset(frame)
				got, err = codec.ReadMessage(&in)
				if err != nil {
					b.Fatal(err)
				}
			}
			if got != text || in.Len() != 0 {
				b.Fatal("incorrect decoded message or unread bytes")
			}
		})
		b.Run(fmt.Sprintf("Write/%d", size), func(b *testing.B) {
			var out bytes.Buffer
			out.Grow(len(frame))
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				out.Reset()
				if err := codec.WriteMessage(&out, text); err != nil {
					b.Fatal(err)
				}
			}
			if !bytes.Equal(out.Bytes(), frame) {
				b.Fatal("incorrect encoded frame")
			}
		})
	}
}

// Each operation includes one server Send and one complete client read on an
// established loopback connection. Allocations include both endpoints.
func BenchmarkSendLoopback(b *testing.B) {
	for _, mode := range []realtime.Transport{realtime.QUIC, realtime.WSS} {
		name := map[realtime.Transport]string{realtime.QUIC: "QUIC", realtime.WSS: "WSS"}[mode]
		b.Run(name, func(b *testing.B) {
			cfg, roots := loopbackConfig()
			cfg.Transports = mode
			ready := make(chan realtime.Connection, 1)
			s, err := realtime.Listen(cfg, func(o *realtime.Options) {
				o.OnMessage = func(_ context.Context, c realtime.Connection, _ string) error {
					ready <- c
					return nil
				}
			})
			if err != nil {
				b.Fatal(err)
			}
			ctx, cancel := context.WithCancel(b.Context())
			stopped := make(chan error, 1)
			go func() { stopped <- s.Serve(ctx) }()
			b.Cleanup(func() {
				cancel()
				select {
				case err := <-stopped:
					if err != nil {
						b.Error(err)
					}
				case <-time.After(5 * time.Second):
					b.Error("shutdown timed out")
				}
			})
			read := openBenchmarkPeer(b, mode, s.Addr(), roots)
			var c realtime.Connection
			select {
			case c = <-ready:
			case <-time.After(5 * time.Second):
				b.Fatal("peer did not become ready")
			}
			text := strings.Repeat("b", 1024)
			b.ReportAllocs()
			b.SetBytes(int64(len(text)))
			for b.Loop() {
				if err := c.Send(ctx, text); err != nil {
					b.Fatal(err)
				}
				if got, err := read(); err != nil || got != text {
					b.Fatalf("received %d bytes, error %v", len(got), err)
				}
			}
		})
	}
}

func openBenchmarkPeer(b *testing.B, mode realtime.Transport, addr string, roots *x509.CertPool) func() (string, error) {
	b.Helper()
	ctx, cancel := context.WithTimeout(b.Context(), 5*time.Second)
	defer cancel()
	tc := &tls.Config{RootCAs: roots}
	if mode == realtime.WSS {
		d := websocket.Dialer{TLSClientConfig: tc}
		c, _, err := d.DialContext(ctx, "wss://"+addr+"/ws", nil)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { c.Close() })
		if err := c.WriteMessage(websocket.TextMessage, []byte("ready")); err != nil {
			b.Fatal(err)
		}
		return func() (string, error) {
			kind, data, err := c.ReadMessage()
			if err == nil && kind != websocket.TextMessage {
				b.Fatal("expected text")
			}
			return string(data), err
		}
	}
	dst, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		b.Fatal(err)
	}
	sock, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { sock.Close() })
	tc.NextProtos = []string{realtime.DefaultProtocol}
	conn, err := quic.Dial(ctx, sock, dst, tc, nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = conn.CloseWithError(0, "") })
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		b.Fatal(err)
	}
	codec := realtime.VarintCodec{}
	if err := codec.WriteMessage(stream, "ready"); err != nil {
		b.Fatal(err)
	}
	return func() (string, error) { return codec.ReadMessage(stream) }
}

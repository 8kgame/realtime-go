# realtime-go

A Go server library for ordered text or binary messages over reliable QUIC streams and secure WebSockets (WSS). Use either listener independently or serve both on one port. The same application callbacks handle both transports.

## Install

Requires Go 1.26 or later.

```sh
go get github.com/8kgame/realtime-go
```

## Echo server

The caller supplies a certificate and a context. Cancel the context to stop the server.

```go
package echo

import (
    "context"
    "crypto/tls"

    "github.com/8kgame/realtime-go"
)

func Run(ctx context.Context, addr string, cert tls.Certificate) error {
    server, err := realtime.Listen(realtime.Config{
        Addr:         addr,
        Certificate:  cert,
        Transports:   realtime.QUIC | realtime.WSS,
    }, func(o *realtime.Options) {
        o.OnMessage = func(ctx context.Context, c realtime.Connection, text string) error {
            return c.Send(ctx, text)
        }
    })
    if err != nil {
        return err
    }
    return server.Serve(ctx)
}
```

## Binary messages

Use `ListenBinary` for an endpoint that carries arbitrary bytes. The listener type is fixed at startup. The following callback can be used with the imports from the echo example.

```go
func binaryEcho(cfg realtime.Config) (*realtime.Server, error) {
    return realtime.ListenBinary(cfg, func(o *realtime.BinaryOptions) {
        o.OnMessage = func(ctx context.Context, c realtime.BinaryConnection, data []byte) error {
            return c.Send(ctx, data)
        }
    })
}
```

- WSS carries one payload per binary message. A text message on this listener triggers close code 1003. Return or wrap `ErrInvalidMessage` in `OnMessage` to signal an invalid binary payload with code 1007. The server attempts a bounded close without sending error text.
- QUIC uses `realtime.DefaultBinaryProtocol` with `realtime.BinaryVarintCodec{}`. Prefix each payload with its length in bytes as a minimal unsigned base-128 varint. Empty messages are valid. The maximum payload is 64 KiB. Use `ListenBinaryWithCodec` with a distinct `QUICProtocol` for custom framing.
- The receiver owns each delivered byte slice. Keep the sending buffer unchanged until `Send` returns. Binary processors must treat inputs as read-only and return the original input or a new owned buffer.
- `BinaryOptions` has the same limits and lifecycle as `Options`. Its `NewProcessor` returns a `BinaryMessageProcessor` whose hooks work with `[]byte`. Both modes enforce the message limit before and after processing.

## Choose listeners

| Transports | Sockets | Client |
| --- | --- | --- |
| `realtime.QUIC` | UDP only | Open a bidirectional QUIC stream and send the first message. |
| `realtime.WSS` | TCP only | Connect a WebSocket to `/ws` over HTTPS and send messages of the configured type. |
| `realtime.QUIC \| realtime.WSS` or zero | UDP and TCP on the same port | Both clients share the same callback API. |

Dual mode requires both binds to succeed. If one fails, the server releases the other. With an ephemeral port, read the selected address from `server.Addr()`. A client that prefers QUIC can try WSS when UDP is unavailable. The client controls this policy. A new connection gets a new ID and never inherits pending messages.

The default QUIC application protocol for text is `realtime.DefaultProtocol`. Each connection uses one client-initiated bidirectional stream. Use `realtime.VarintCodec{}` to read and write messages. It prefixes the UTF-8 payload with its byte length as an unsigned base-128 varint. A host may supply its own concurrency-safe `StreamCodec` together with a distinct `QUICProtocol`. Bound allocations in the codec and consume exactly one message per read. The payload limit is 64 KiB on both transports.

Set `WebSocketPath` to change the exact WSS route. Other paths return 404 unless the host supplies `Options.Fallback`. The WebSocket upgrader uses its default same-origin check.

## Handle sessions

- `OnConnect` can reject a connection by returning an error. QUIC peers must make the first stream visible before this callback runs.
- `OnMessage` is required. Calls run in order per connection, with different connections handled concurrently. An error ends that session.
- `OnDisconnect` runs once after an admitted session ends. Keep cleanup short. The server waits for callbacks to finish.
- `Connection.Send` serializes concurrent writes. Call it in application order when ordering matters. Success means the write completed locally. Use application acknowledgments when delivery must be confirmed.
- `Server.Stats()` reports active connections, messages, timeouts, backpressure, write failures and callback panics. Each counter is read independently.

Honor context cancellation and bound time spent in callbacks. A WebSocket reader can hold one pending message while a callback runs. A busy callback can delay disconnect detection when more messages are waiting.

## Process messages

Set `Options.NewProcessor` to construct a `MessageProcessor` for each connection. Both QUIC and WSS use the same hooks. Set `RequireProcessor` for a listener that must reject missing configuration before it binds. The default leaves application messages unchanged.

```go
func configure(o *realtime.Options) {
    o.RequireProcessor = true
    o.NewProcessor = func(ctx context.Context, info realtime.ConnectionInfo) (realtime.MessageProcessor, error) {
        return realtime.MessageProcessor{
            Inbound: func(_ context.Context, text string) (string, error) {
                return strings.TrimSpace(text), nil
            },
            Outbound: func(_ context.Context, text string) (string, error) {
                return strings.ToUpper(text), nil
            },
        }, nil
    }
    o.OnMessage = func(ctx context.Context, c realtime.Connection, text string) error {
        return c.Send(ctx, text)
    }
}
```

This example uses the standard `strings` package for formatting. The host supplies any validation and application policy.

- The factory runs before admission to the application. An error, a panic, or a missing direction ends that connection. A returned `Close` callback runs once after processing stops, including on initialization failure.
- Inbound processing runs before `OnMessage`. Outbound processing runs under the serialized writer, including for server pushes. Keep each direction ordered and make shared state safe for concurrent reads and writes. Calling `Send` from `Outbound` would wait for the current writer.
- Invalid output or a processing error ends the connection without sending the original payload. The library exposes failure counts through `Stats.ProcessingFailures`. Both input and output must fit the message limit.
- Outbound processing uses the same write deadline as the send. Hooks must return promptly on cancellation.

## Retry connection attempts

Use `RetryDial` with a host-provided dialer. The function only retries failures explicitly approved by `ShouldRetry`. For example, a caller using the standard `net` package can opt into retries for a temporary DNS condition.

```go
func connect(ctx context.Context, dial func(context.Context) (net.Conn, error)) (net.Conn, error) {
    return realtime.RetryDial(ctx, realtime.RetryPolicy{
        MaxAttempts: 3,
        ShouldRetry: func(err error) bool {
            var dns *net.DNSError
            return errors.As(err, &dns) && dns.IsTemporary
        },
    }, dial)
}
```

The first dial counts as an attempt. The zero policy makes a single attempt. Delays use jitter between half and all of a ceiling that doubles from 100 ms to a maximum of 5 s by default. Context cancellation and deadline errors stop retries. The dialer owns failed attempts, and the caller owns a successful connection. Choose one layer to retry. Keep writes outside the dialer so retries cannot replay application messages. The server does not initiate outgoing connections.

## Resource limits

| Option | Default | Scope |
| --- | --- | --- |
| MaxConnections | unlimited | Sessions across listeners, including upgrades, pending streams and cleanup |
| MaxPendingSends | 32 | Active writer plus callers waiting to send on one connection |
| WriteTimeout | 10s | Queueing and writing together, subject to earlier context deadlines |
| StreamOpenTimeout | 10s | Waiting for the first QUIC stream |
| FrameReadTimeout | 10s | Reading one QUIC message from its first byte |
| DrainTimeout | 3s | Final QUIC reply after the peer finishes sending |

Set a positive connection budget to reject excess sessions while existing peers continue. The limit applies after the transport handshake. Monitor `Stats.CapacityRejections` to track rejected sessions.

Zero selects the default. Negative limits fail at startup. A send rejected with `ErrBackpressure` writes no bytes. A canceled queued send leaves the active writer alone. An interrupted write can leave a partial message, so the connection closes. A quiet stream has no application read timer. QUIC transport idle limits still apply.

Call `Serve` once. Cancel its context or call `Close` to request shutdown, then wait for `Serve` to return before rebinding. Calling `Close` before `Serve` releases unused sockets.

## Test

```sh
go vet ./...
go test -race -shuffle=on ./...
go test -run '^$' -bench . -benchmem ./...
```

The tests use loopback sockets and temporary test servers. They exercise simultaneous listeners, partial startup rollback, callback isolation, cancellation, message boundaries, send limits and half-close delivery.

## License

[MIT](LICENSE). The library uses [quic-go](https://github.com/quic-go/quic-go) and [Gorilla WebSocket](https://github.com/gorilla/websocket) as Go module dependencies.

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

- WSS carries one payload per binary message. A text message on this listener triggers close code 1003.
- Return or wrap `ErrInvalidMessage` in `OnMessage` to signal an invalid binary payload. WSS sends close code 1007 and QUIC sends application error `realtime.QUICInvalidMessageCode` (1007). Malformed or truncated binary QUIC frames also receive this code. A custom binary codec should return `ErrInvalidMessage` for invalid input or `io.ErrUnexpectedEOF` for incomplete messages. Close notices are best effort and omit the error text.
- QUIC uses `realtime.DefaultBinaryProtocol` with `realtime.BinaryVarintCodec{}`. Prefix each payload with its length in bytes as a minimal unsigned base-128 varint. Empty messages are valid. The maximum payload is 64 KiB. Use `ListenBinaryWithCodec` with a distinct `QUICProtocol` for custom framing.
- The receiver owns each delivered byte slice. Keep the sending buffer unchanged until `Send` returns. Binary processors must treat inputs as read-only and return the original input or a new owned buffer.
- `BinaryOptions` has the same limits and lifecycle as `Options`. Its `NewProcessor` returns a `BinaryMessageProcessor` whose hooks work with `[]byte`. Both modes enforce the message limit before and after processing.

## Choose listeners

| Transports | Sockets | Client |
| --- | --- | --- |
| `realtime.QUIC` | UDP only | Open a bidirectional QUIC stream and send the first message. |
| `realtime.WSS` | TCP only | Connect a WebSocket to `/ws` over HTTPS and send messages of the configured type. |
| `realtime.QUIC \| realtime.WSS` or zero | UDP and TCP on the same port | Both clients share the same callback API. |

Dual mode requires both binds to succeed. If one fails, the server releases the other. With port zero, a TCP port may already be occupied on UDP. In that case the server releases TCP and tries up to eight candidates in total. A fixed port is never changed. Read the selected address from `server.Addr()`. A client that prefers QUIC can try WSS when UDP is unavailable. The client controls this policy. A new connection gets a new ID and never inherits pending messages.

The default QUIC application protocol for text is `realtime.DefaultProtocol`. Each connection uses one client-initiated bidirectional stream. Use `realtime.VarintCodec{}` to read and write messages. It prefixes the UTF-8 payload with its byte length as an unsigned base-128 varint. A host may supply its own concurrency-safe `StreamCodec` together with a distinct `QUICProtocol`. Bound allocations in the codec and consume exactly one message per read. The payload limit is 64 KiB on both transports.

Set `WebSocketPath` to change the exact WSS route. Other paths return 404 unless the host supplies `Options.Fallback`. The WebSocket upgrader uses its default same-origin check.

## Handle sessions

- `OnConnect` can reject a connection by returning an error. QUIC peers must make the first stream visible before this callback runs.
- `OnMessage` is required. Calls run in order per connection, with different connections handled concurrently. An error ends that session.
- `OnDisconnect` runs once after an admitted session ends. Keep cleanup short. The server waits for callbacks to finish.
- `Connection.Send` serializes concurrent writes. Call it in application order when ordering matters. Success means the write completed locally. Use application acknowledgments when delivery must be confirmed.
- A peer can finish sending on QUIC and continue reading. Once the server sees a FIN, it rejects new and queued sends with `ErrClosed`. The active send, including any outbound processing, can finish within the drain and write deadlines. Caller cancellation, a remote stop or a connection close still interrupts it.
- `Server.Stats()` reports active connections, admission, messages, timeouts, backpressure, write failures and callback panics. Each counter is read independently.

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
| MaxPendingHandshakes | unlimited | Combined TCP sockets before upgrade and QUIC handshakes before acceptance |
| HandshakesPerSecond | unlimited | Shared rate of new handshakes across both listeners |
| HandshakeBurst | one second of rate | Initial and maximum handshake allowance |
| HandshakeTimeout | 5s | WSS handshake stages and QUIC handshake inactivity |
| MaxConnections | unlimited | Sessions across listeners, including upgrades, pending streams and cleanup |
| StreamOpenTimeout | 10s | Waiting for the first QUIC stream |
| FirstMessageTimeout | disabled | WSS upgrade or QUIC acceptance through the first complete message |
| IdleTimeout | disabled | Interval between complete inbound messages |
| FrameReadTimeout | 10s | Reading one message from its first byte, including WebSocket fragments |
| MessagesPerSecond | unlimited | Inbound message rate per connection |
| MessageBurst | one second of rate | Initial and maximum message allowance per connection |
| MaxPendingSends | 32 | Active writer plus callers waiting to send on one connection |
| WriteTimeout | 10s | Queueing, processing and writing, including WSS control frame contention |
| DrainTimeout | 3s | Final QUIC reply after the peer finishes sending |

Zero selects the default. Negative values or a burst without a positive rate fail at startup. Rates use token buckets that refill on demand. The server keeps no per-address table and sends no periodic application heartbeat.

### Handshake and session admission

Set `MaxPendingHandshakes` to bound work before a session is established. A TCP socket occupies a slot until it closes or the server hands it off to a WebSocket. QUIC releases its slot on acceptance or handshake failure. Near the configured limit, QUIC may request address validation. The QUIC transport also limits total handshake duration to twice `HandshakeTimeout`.

Set `AllowHandshake` for an optional early filter. It runs before the shared rate check and must be fast, nonblocking and safe for concurrent calls. Addresses may be unverified. A false result or panic rejects the attempt. A refused QUIC dial can generate multiple attempts. Monitor `Stats.PendingHandshakes` and `Stats.HandshakeRejections` when handshake controls are enabled.

Enabling a handshake limit, filter or explicit handshake timeout also bounds HTTP read, write and idle time for fallback requests and failed upgrades. The server limits HTTP diagnostic output to a burst of four entries and one additional entry per second. Keep fallback handlers responsive to cancellation.

Set `MaxConnections` to bound sessions after the transport handshake. Excess sessions are rejected without interrupting existing peers. Monitor `Stats.CapacityRejections` separately from handshake rejections.

### Message limits

`FirstMessageTimeout` includes the wait for a QUIC stream. `IdleTimeout` applies after the first complete message. Control frames and partial messages never extend either deadline. The earliest applicable deadline wins. Quiet sessions have no application read timer by default. QUIC transport idle limits still apply.

Exceeding the inbound message allowance closes the offending session before processing or dispatch, with WSS code 1008 or QUIC application error `realtime.QUICRateLimitCode` (1008). The server sends no error text. Track these closures through `Stats.RateLimitRejections`.

A send rejected with `ErrBackpressure` writes no bytes. A canceled queued send leaves the active writer alone. The earlier of the caller deadline and `WriteTimeout` bounds a send. An interrupted write can leave a partial message, so the connection closes.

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

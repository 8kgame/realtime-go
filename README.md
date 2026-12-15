# realtime-go

A Go server library for ordered UTF-8 messages over reliable QUIC streams and secure WebSockets (WSS). Use either listener independently or serve both on one port. The same application callbacks handle both transports.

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

## Choose listeners

| Transports | Sockets | Client |
| --- | --- | --- |
| `realtime.QUIC` | UDP only | Open a bidirectional QUIC stream and send the first message. |
| `realtime.WSS` | TCP only | Connect a WebSocket to `/ws` over HTTPS and send text messages. |
| `realtime.QUIC \| realtime.WSS` or zero | UDP and TCP on the same port | Both clients share the same callback API. |

Dual mode requires both binds to succeed. If one fails, the server releases the other. With an ephemeral port, read the selected address from `server.Addr()`. A client that prefers QUIC can try WSS when UDP is unavailable. The client controls this policy. A new connection gets a new ID and never inherits pending messages.

The default QUIC application protocol is `realtime.DefaultProtocol`. Each connection uses one client-initiated bidirectional stream. Use `realtime.VarintCodec{}` to read and write messages. It prefixes the UTF-8 payload with its byte length as an unsigned base-128 varint. A host may supply its own concurrency-safe `StreamCodec` together with a distinct `QUICProtocol`. Bound allocations in the codec and consume exactly one message per read. The payload limit is 64 KiB on both transports.

Set `WebSocketPath` to change the exact WSS route. Other paths return 404 unless the host supplies `Options.Fallback`. The WebSocket upgrader uses its default same-origin check.

## Handle sessions

- `OnConnect` can reject a connection by returning an error. QUIC peers must make the first stream visible before this callback runs.
- `OnMessage` is required. Calls run in order per connection, with different connections handled concurrently. An error ends that session.
- `OnDisconnect` runs once after an admitted session ends. Keep cleanup short. The server waits for callbacks to finish.
- `Connection.Send` serializes concurrent writes. Call it in application order when ordering matters. Success means the write completed locally. Use application acknowledgments when delivery must be confirmed.
- `Server.Stats()` reports active connections, messages, timeouts, backpressure, write failures and callback panics. Each counter is read independently.

Honor context cancellation and bound time spent in callbacks. A WebSocket reader can hold one pending message while a callback runs. A busy callback can delay disconnect detection when more messages are waiting.

## Resource limits

| Option | Default | Scope |
| --- | --- | --- |
| MaxPendingSends | 32 | Active writer plus callers waiting to send on one connection |
| WriteTimeout | 10s | Queueing and writing together, subject to earlier context deadlines |
| StreamOpenTimeout | 10s | Waiting for the first QUIC stream |
| FrameReadTimeout | 10s | Reading one QUIC message from its first byte |
| DrainTimeout | 3s | Final QUIC reply after the peer finishes sending |

Zero selects the default. Negative limits fail at startup. A send rejected with `ErrBackpressure` writes no bytes. A canceled queued send leaves the active writer alone. An interrupted write can leave a partial message, so the connection closes. A quiet stream has no application read timer. QUIC transport idle limits still apply.

Call `Serve` once. Cancel its context or call `Close` to request shutdown, then wait for `Serve` to return before rebinding. Calling `Close` before `Serve` releases unused sockets.

## Test

```sh
go vet ./...
go test -race -shuffle=on ./...
```

The tests use loopback sockets and temporary test servers. They exercise simultaneous listeners, partial startup rollback, callback isolation, cancellation, message boundaries, send limits and half-close delivery.

## License

[MIT](LICENSE). The library uses [quic-go](https://github.com/quic-go/quic-go) and [Gorilla WebSocket](https://github.com/gorilla/websocket) as Go module dependencies.

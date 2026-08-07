# yuumi

[![CI](https://github.com/YuumiConnectionLibrary/yuumi/actions/workflows/ci.yml/badge.svg)](https://github.com/YuumiConnectionLibrary/yuumi/actions/workflows/ci.yml)

Go client SDK for Yuumi Wire Protocol version 1. Go is the only logical client
and owns the only listener. C++, Python, Rust, and TypeScript engines connect to
that listener as dialers.

Yuumi does not start, stop, discover, supervise, or restart an engine process.
Those decisions and the endpoint token handoff remain application policy.

## Install

```bash
go get github.com/YuumiConnectionLibrary/yuumi
```

The SDK uses a Unix domain stream socket on Linux and macOS and a byte-stream
Windows Named Pipe through `github.com/Microsoft/go-winio`. It never opens TCP
and requires no CGO toolchain.

## Open the Go listener

The application chooses an endpoint name and distributes the generated token to
its engine through arguments, environment, configuration, or another explicit
application mechanism.

```go
token, err := yuumi.GenerateToken()
if err != nil {
    log.Fatal(err)
}

client, err := yuumi.NewClient(yuumi.Config{
    EndpointName: "my-service",
    Token:        token,
})
if err != nil {
    log.Fatal(err)
}

if err := client.Open(); err != nil {
    log.Fatal(err)
}
defer client.Close()
```

`NewClient` validates and copies configuration without touching transport or
starting goroutines. `Open` probes, protects, and opens the platform endpoint,
then returns as soon as listening is ready. The engine may connect later.

The canonical addresses are:

- Windows: `\\.\pipe\yuumi-<endpoint-name>-<token>`
- Linux/macOS: `<os-temp-dir>/yuumi-<sha256-prefix>.sock`

The Unix digest includes both endpoint name and token. The socket has mode
`0600`; the Windows pipe has a protected current-user DACL and rejects remote
clients.

## Wait for a session

An accepted connection is only a candidate. Go sends the handshake after
accepting it and publishes the session only after a valid ACK and mandatory
session assignment.

```go
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()

session, err := client.WaitConnected(ctx)
if err != nil {
    log.Fatal(err)
}
log.Printf("session=%s epoch=%d", session.SessionID, session.Epoch)
```

Invalid candidates are closed without consuming the session slot. Exactly one
established session is active at a time. After disconnect, the same client
keeps listening; a later engine receives a new session ID and a strictly higher
local epoch. No process is launched or restarted.

## Inbound traffic and lifecycle

The inbound paths do not overlap:

- correlated replies go only to `Request`;
- unsolicited application payloads go only to `Messages`;
- Control and lifecycle events go only to SDK state and callbacks.

```go
client.OnConnected(func(session yuumi.SessionView) {
    log.Printf("connected epoch=%d", session.Epoch)
})
client.OnDisconnected(func(event yuumi.DisconnectEvent) {
    log.Printf("disconnected epoch=%d reason=%s", event.Session.Epoch, event.Reason)
})
client.OnHeartbeat(func(event yuumi.HeartbeatEvent) {
    log.Printf("heartbeat epoch=%d timestamp=%d", event.Session.Epoch, event.Timestamp)
})
client.OnError(func(err error) {
    log.Printf("yuumi: %v", err)
})

for message := range client.Messages() {
    log.Printf("epoch=%d channel=%d payload=%v", message.Epoch, message.Channel, message.Data)
}
```

Callbacks are serialized and never run on accept or I/O goroutines. Message and
callback queues are bounded. A full queue is a terminal backpressure error for
that session: accepted events keep their order, pending requests fail, the
session closes, and the client returns to listening.

## Send and request

`Send` is an uncorrelated write on the client-output Command or Data channel:

```go
err := client.Send(map[string]any{"action": "refresh"}, yuumi.ChannelCommand)
```

`Request` requires negotiated `CapabilityCorrelation`. A context deadline takes
precedence over the configured request timeout. Requests are never retried on a
replacement session.

```go
data, channel, err := client.Request(
    ctx,
    map[string]any{"action": "load"},
    yuumi.ChannelCommand,
)
```

Use `Decode` to convert a decoded JSON or MessagePack value into an application
type without requiring a payload envelope:

```go
var response LoadResponse
if err := yuumi.Decode(data, &response); err != nil {
    log.Fatal(err)
}
```

## Options

```go
client, err := yuumi.NewClient(yuumi.Config{
    EndpointName: "my-service",
    Token:        token,
    Listen: yuumi.ListenOptions{
        Heartbeat: yuumi.HeartbeatOptions{
            Interval:      30 * time.Second,
            MissThreshold: 3,
            Disabled:      false,
        },
        RequestTimeout: 30 * time.Second,
        MessageBuffer:  64,
        CallbackBuffer: 64,
    },
})
```

Optional fields have useful zero values: heartbeat is enabled, timeouts use the
contract defaults, both application queues have capacity 64, both encodings are
offered, correlation is advertised, and no expected engine PID check is added.

## Close

`Close` is permanent and idempotent. It unblocks accept, candidate handshake,
session I/O, `WaitConnected`, and pending requests; releases the listener and
owned endpoint; stops callbacks; and finally closes `Messages`. A closed client
cannot be reopened.

## Runner is outside the contract

`Runner` remains an optional application convenience for launching an arbitrary
command. The Client API never imports or calls it. Using Yuumi does not require
`Runner`, and restart policy, token handoff, output capture, and shutdown policy
remain the application's responsibility.

## Contracts

- [Wire Protocol](https://github.com/YuumiConnectionLibrary/yuumi-spec/blob/dev/PROTOCOL.md)
- [Go Client API](https://github.com/YuumiConnectionLibrary/yuumi-spec/blob/dev/CLIENT_API.md)
- [Client Conformance](https://github.com/YuumiConnectionLibrary/yuumi-spec/blob/dev/CLIENT_CONFORMANCE.md)

## Cross-SDK integration

The file interop_test.go is a build-tagged, package-level test driver used only
by the four engine repositories. It runs one shared scenario set against a real
engine process: negotiation, opaque and correlated traffic, fragmented and
maximum payloads, oversized rejection, heartbeat progress, backpressure, both
disconnect directions, explicit reconnect, stale authority, timeout, fragment
expiry, responder reuse, and endpoint/process cleanup.

The engine adapters set YUUMI_INTEROP_COMMAND and invoke:

    go test -tags=interop -run ^TestGoEngineInterop$ -count=1 -timeout 150s

Running the tagged test without a real engine command fails; it never reports a
skip. Ordinary go test ./... remains the standalone Client conformance suite.

The required CI matrix, immutable spec pin, artifacts, timeout, cleanup, and
local equivalents are documented in [`CI.md`](CI.md).

## Requirements

- Go 1.26+
- Linux, macOS, or Windows

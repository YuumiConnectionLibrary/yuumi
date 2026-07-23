# yuumi

[![CI](https://github.com/YuumiConnectionLibrary/yuumi/actions/workflows/ci.yml/badge.svg)](https://github.com/YuumiConnectionLibrary/yuumi/actions/workflows/ci.yml)

Go client SDK for the Yuumi Wire Protocol version 1. The Go process is the shell
and the only client role; C++, Python, Rust, and TypeScript host logic engines.

## Install

```bash
go get github.com/YuumiConnectionLibrary/yuumi
```

The SDK uses Unix domain sockets on Linux and macOS and Windows Named Pipes via
`github.com/Microsoft/go-winio`. It never opens a TCP connection and requires no
CGO toolchain.

## Connect

The endpoint name and token are application-owned. Generate a token once, pass
it to the engine through an application-defined mechanism, and use the same
value when connecting the Go shell.

```go
token, err := yuumi.GenerateToken()
if err != nil {
    log.Fatal(err)
}

client, err := yuumi.Connect("my-service", token)
if err != nil {
    log.Fatal(err)
}
defer client.Close()
```

`Connect` validates both inputs before transport access. The derived address is
`<os-temp-dir>/yuumi-<name>-<token>.sock` on Linux and macOS and
`\\.\pipe\yuumi-<name>-<token>` on Windows.

## Inbound traffic

The three inbound paths do not overlap:

- `Request` receives only the response with its correlation identifier.
- `Messages` receives only unsolicited application traffic.
- lifecycle callbacks receive Control and connection events.

```go
client.OnError(func(err error) {
    log.Printf("yuumi: %v", err)
})
client.OnHeartbeat(func(ts int64) {
    log.Printf("heartbeat: %d", ts)
})
client.OnReconnect(func(sessionID string, epoch uint64) {
    log.Printf("new session=%s epoch=%d", sessionID, epoch)
})

go func() {
    for message := range client.Messages() {
        log.Printf("channel=%d payload=%v", message.Channel, message.Data)
    }
}()
```

The message channel is buffered to 64 entries by default. If it fills, the read
loop continues, drops the new unsolicited message, and reports a
`MessageDroppedError` through `OnError`.

## Fire-and-forget and request/response

`Send` remains the uncorrelated, fire-and-forget path:

```go
err := client.Send(map[string]any{"action": "refresh"}, yuumi.ChannelCommand)
```

`Request` requires negotiated `CapabilityCorrelation` and fails before writing
when the engine did not announce it. A context deadline takes precedence over
the configured default timeout.

```go
ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
defer cancel()

data, channel, err := client.Request(
    ctx,
    map[string]any{"action": "load"},
    yuumi.ChannelCommand,
)
```

Use `Decode` to convert objects, arrays, or scalar wire values into application
types without depending on the negotiated encoding:

```go
var response LoadResponse
if err := yuumi.Decode(data, &response); err != nil {
    log.Fatal(err)
}
```

## Options

```go
client, err := yuumi.Connect("my-service", token, yuumi.ConnectOptions{
    Reconnect: yuumi.ReconnectPolicy{
        MaxAttempts:  5,
        InitialDelay: 100 * time.Millisecond,
        MaxDelay:     2 * time.Second,
    },
    Heartbeat: yuumi.HeartbeatOptions{
        Interval:      30 * time.Second,
        MissThreshold: 3,
        Disabled:      false,
    },
    RequestTimeout: 30 * time.Second,
    MessageBuffer:  64,
})
```

The zero value is usable: heartbeat is active, request timeout is 30 seconds,
the message buffer is 64, and automatic reconnection is disabled. A successful
replacement connection is a new session: pending requests fail with
`SessionLostError`, fragment state is discarded, and `Epoch` increments.

## Runner is outside the contract

`Runner` is an optional application convenience for launching an arbitrary
engine command. It is not part of the Yuumi Client API or Wire Protocol. Engine
SDKs do not need an equivalent, and endpoint flags, restart policy, token
handoff, and shutdown decisions remain application responsibilities.

```go
runner := &yuumi.Runner{
    BinaryPath: "./my-engine",
    Args:       []string{"--application-defined-flag", "value"},
    OnCrash:    func(err error) { log.Printf("engine exited: %v", err) },
}
```

## Contracts

- [Wire Protocol](https://github.com/YuumiConnectionLibrary/yuumi-spec/blob/dev/PROTOCOL.md)
- [Go Client API](https://github.com/YuumiConnectionLibrary/yuumi-spec/blob/dev/CLIENT_API.md)

## Requirements

- Go 1.24+
- Linux, macOS, or Windows

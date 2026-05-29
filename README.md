# yuumi

[![CI](https://github.com/YuumiConnectionLibrary/yuumi/actions/workflows/ci.yml/badge.svg)](https://github.com/YuumiConnectionLibrary/yuumi/actions/workflows/ci.yml)

> Go client SDK for the [Yuumi IPC protocol](https://github.com/YuumiConnectionLibrary/yuumi-spec) — connect your Go frontend to a backend written in any language.

## Install

```bash
go get github.com/YuumiConnectionLibrary/yuumi
```

No CGO. No OS-level dependencies. Pure Go.

## Quick start

```go
import yuumi "github.com/YuumiConnectionLibrary/yuumi"

client, err := yuumi.Connect("my-service")
if err != nil {
    log.Fatal(err)
}
defer client.Close()

client.OnMessage(func(data map[string]interface{}, ch yuumi.Channel) {
    fmt.Printf("channel=%d payload=%v\n", ch, data)
})
client.OnHeartbeat(func(ts int64) {
    fmt.Printf("heartbeat ts=%d\n", ts)
})

client.Listen()
client.Send(map[string]interface{}{"action": "ping"}, yuumi.ChannelCommand)
```

## Starting a server process

`Runner` manages the lifecycle of an external server binary:

```go
runner := &yuumi.Runner{
    BinaryPath: "./my-server",
    PipeName:   "my-service",
    OnCrash:    func(err error) { log.Println("server crashed:", err) },
}
if err := runner.Start(context.Background()); err != nil {
    log.Fatal(err)
}
defer runner.Stop()
```

## Reconnect policy

```go
client, err := yuumi.Connect("my-service", yuumi.ReconnectPolicy{
    MaxAttempts:  5,
    InitialDelay: 100 * time.Millisecond,
    MaxDelay:     2 * time.Second,
})
```

## API reference

| Symbol | Description |
|---|---|
| `Connect(pipeName, ...ReconnectPolicy)` | Dial, handshake, start read loop |
| `NewClientFromConn(conn, encoding)` | Wrap an existing connection (useful for tests) |
| `client.Send(data, channel)` | Encode and send a data frame |
| `client.Receive()` | Read one frame synchronously |
| `client.Listen()` | Start background receive goroutine |
| `client.OnMessage(fn)` | Register callback for data frames |
| `client.OnHeartbeat(fn)` | Register callback for heartbeat frames |
| `client.Close()` | Shut down the connection |
| `Runner.Start(ctx)` | Start server binary, wire pipe name |
| `Runner.Stop()` | Send interrupt to server process |
| `Runner.GetPID()` | Return server process PID |

## Channels

| Constant | Value | Purpose |
|---|---|---|
| `ChannelControl` | `0` | Heartbeat, lifecycle |
| `ChannelCommand` | `1` | Commands to server |
| `ChannelLog` | `2` | Log output from server |
| `ChannelData` | `3` | Application payload |

## Requirements

- Go 1.24+
- Linux, macOS, Windows 10 1803+

## Wire protocol

See [yuumi-spec](https://github.com/YuumiConnectionLibrary/yuumi-spec) for the canonical wire format and conformance test vectors.

## Issues

Questions or problems? [Open an issue](https://github.com/YuumiConnectionLibrary/yuumi/issues).

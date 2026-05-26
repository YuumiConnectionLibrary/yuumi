# yuumi

[![CI](https://github.com/YuumiConnectionLibrary/yuumi/actions/workflows/ci.yml/badge.svg)](https://github.com/YuumiConnectionLibrary/yuumi/actions/workflows/ci.yml)

> Go client for the [Yuumi IPC protocol](https://github.com/YuumiConnectionLibrary/yuumi-spec) — use this when your backend is written in a language other than Go.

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
    fmt.Println("received:", data, "on channel:", ch)
})

client.Listen()
client.Send(map[string]interface{}{"action": "ping"}, yuumi.ChannelCommand)
```

## Wire protocol

See [yuumi-spec](https://github.com/YuumiConnectionLibrary/yuumi-spec) for the canonical wire format definition.

## Requirements

- Go 1.24+
- Platform: Windows, Linux, macOS

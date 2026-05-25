# yuumi

> Lightweight, language-agnostic IPC library — Unix socket transport with MessagePack/JSON framing.

## Repositories

| Repo | Description | Badge |
|---|---|---|
| [yuumi-spec](https://github.com/ilmartotch/yuumi-spec) | Wire protocol specification + test vectors | [![Spec](https://github.com/ilmartotch/yuumi-spec/actions/workflows/validate.yml/badge.svg)](https://github.com/ilmartotch/yuumi-spec/actions/workflows/validate.yml) |
| [yuumi-go](https://github.com/ilmartotch/yuumi-go) | Go SDK — `go get github.com/ilmartotch/yuumi-go` | [![CI](https://github.com/ilmartotch/yuumi-go/actions/workflows/ci.yml/badge.svg)](https://github.com/ilmartotch/yuumi-go/actions/workflows/ci.yml) |
| [yuumi-cpp](https://github.com/ilmartotch/yuumi-cpp) | C++23 header-only implementation | [![CI](https://github.com/ilmartotch/yuumi-cpp/actions/workflows/ci.yml/badge.svg)](https://github.com/ilmartotch/yuumi-cpp/actions/workflows/ci.yml) |

## What is Yuumi?

Yuumi is a minimal IPC protocol for connecting processes written in different languages over Unix domain sockets.

- **Binary framing** — 6-byte header (length + channel), max 16 MiB payload
- **Encoding negotiation** — JSON or MessagePack, chosen at handshake
- **Multiplexed channels** — Control, Command, Log, Data
- **Cross-platform** — Windows (AF_UNIX), Linux, macOS

## Wire protocol

The protocol is fully documented in [yuumi-spec/PROTOCOL.md](https://github.com/ilmartotch/yuumi-spec/blob/main/PROTOCOL.md) with binary test vectors for conformance testing.

## Quick start (Go)

```bash
go get github.com/ilmartotch/yuumi-go
```

```go
import yuumi "github.com/ilmartotch/yuumi-go"

client, err := yuumi.Connect("my-service")
if err != nil { log.Fatal(err) }
defer client.Close()

client.OnMessage(func(data map[string]interface{}, ch yuumi.Channel) {
    fmt.Println(data)
})
client.Listen()
```

## Transport address behavior

- Pipe names are normalized to ≤ 64 bytes before resolving to `<os_temp_dir>/<name>.sock`
- Never hardcodes `/tmp` or `%TEMP%` — uses `os.TempDir()` (Go) / `std::filesystem::temp_directory_path()` (C++)

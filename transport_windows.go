//go:build windows

package yuumi

import (
	"context"
	"net"

	"github.com/Microsoft/go-winio"
)

func platformTransportAddress(stem string) (string, error) {
	return `\\.\pipe\` + stem, nil
}

func dialTransport(ctx context.Context, address string) (net.Conn, error) {
	return winio.DialPipeContext(ctx, address)
}

/*
 * transport_windows.go: Windows Named Pipe client transport.
 * - Derives the canonical local pipe name without using filesystem temporary paths.
 * - Uses Microsoft/go-winio as the only approved Windows transport dependency.
 * - Dials Named Pipes directly and provides no AF_UNIX or TCP fallback.
 */

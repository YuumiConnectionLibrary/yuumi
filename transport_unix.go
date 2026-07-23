//go:build !windows

package yuumi

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"syscall"
)

func platformTransportAddress(stem string) (string, error) {
	address := filepath.Join(os.TempDir(), stem+".sock")
	if len(address) >= len(syscall.RawSockaddrUnix{}.Path) {
		return "", &ConfigurationError{Field: "address", Message: fmt.Sprintf("Unix socket path is %d bytes; platform limit is %d", len(address), len(syscall.RawSockaddrUnix{}.Path)-1)}
	}
	return address, nil
}

func dialTransport(ctx context.Context, address string) (net.Conn, error) {
	var dialer net.Dialer
	return dialer.DialContext(ctx, "unix", address)
}

/*
 * transport_unix.go: Linux and macOS client transport.
 * - Derives the socket path from the OS temporary directory and canonical endpoint stem.
 * - Rejects paths that cannot fit the platform sockaddr_un structure without truncation.
 * - Dials only Unix domain stream sockets and never falls back to a network transport.
 */

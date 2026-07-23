//go:build !windows

package yuumi

import (
	"net"
	"os"
	"testing"
)

func startTestListener(t *testing.T, address string) (net.Listener, func()) {
	t.Helper()
	_ = os.Remove(address)
	listener, err := net.Listen("unix", address)
	if err != nil {
		t.Fatalf("listen on Unix socket: %v", err)
	}
	return listener, func() {
		_ = listener.Close()
		_ = os.Remove(address)
	}
}

/*
 * transport_test_unix.go: Linux and macOS listener fixture for client reconnect tests.
 */

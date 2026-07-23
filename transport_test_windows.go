//go:build windows

package yuumi

import (
	"net"
	"testing"

	"github.com/Microsoft/go-winio"
)

func startTestListener(t *testing.T, address string) (net.Listener, func()) {
	t.Helper()
	listener, err := winio.ListenPipe(address, nil)
	if err != nil {
		t.Fatalf("listen on Named Pipe: %v", err)
	}
	return listener, func() {
		_ = listener.Close()
	}
}

/*
 * transport_test_windows.go: Windows Named Pipe listener fixture for client reconnect tests.
 */

//go:build linux || darwin

package yuumi

import (
	"context"
	"net"
	"os"
	"testing"
)

func dialTestTransport(ctx context.Context, address string) (net.Conn, error) {
	var dialer net.Dialer
	return dialer.DialContext(ctx, "unix", address)
}

func TestUnixSocketSecurityStaleCleanupAndOwnedCleanup(t *testing.T) {
	client := newConfiguredTestClient(t, ListenOptions{})
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: client.address, Net: "unix"})
	if err != nil {
		t.Fatalf("create stale socket: %v", err)
	}
	stale.SetUnlinkOnClose(false)
	if err := stale.Close(); err != nil {
		t.Fatalf("close stale socket: %v", err)
	}
	if err := client.Open(); err != nil {
		t.Fatalf("Open after stale socket: %v", err)
	}
	info, err := os.Stat(client.address)
	if err != nil {
		t.Fatalf("stat listener socket: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("socket mode = %#o, want 0600", info.Mode().Perm())
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(client.address); !os.IsNotExist(err) {
		t.Fatalf("owned socket remains after Close: %v", err)
	}
}

/*
 * transport_test_unix.go: Native Unix listener security, refused-stale replacement, and owned-node cleanup.
 */

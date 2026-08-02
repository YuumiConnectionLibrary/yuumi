//go:build linux || darwin

package yuumi

import (
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"time"
)

type ownedUnixListener struct {
	*net.UnixListener
	address string
	owned   os.FileInfo
}

func platformTransportAddress(name string, token Token) (string, error) {
	return unixAddress(os.TempDir(), name, token, len(syscall.RawSockaddrUnix{}.Path)-1)
}

func openTransportListener(address string) (net.Listener, error) {
	info, err := os.Lstat(address)
	if err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, &ClientError{Kind: ErrorSecurity, Phase: "probe", Message: "canonical endpoint exists and is not a socket"}
		}
		probe, dialErr := net.DialTimeout("unix", address, 150*time.Millisecond)
		if dialErr == nil {
			_ = probe.Close()
			return nil, &ClientError{Kind: ErrorEndpointLive, Phase: "probe", Message: "canonical endpoint already has a live listener"}
		}
		if !errors.Is(dialErr, syscall.ECONNREFUSED) {
			return nil, &ClientError{Kind: ErrorTransport, Phase: "probe", Message: "cannot prove existing endpoint stale", Cause: dialErr}
		}
		if err := os.Remove(address); err != nil {
			return nil, &ClientError{Kind: ErrorTransport, Phase: "stale_cleanup", Message: "remove refused Unix socket", Cause: err}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, &ClientError{Kind: ErrorTransport, Phase: "probe", Message: "inspect canonical endpoint", Cause: err}
	}

	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: address, Net: "unix"})
	if err != nil {
		return nil, &ClientError{Kind: ErrorTransport, Phase: "listen", Message: "open Unix listener", Cause: err}
	}
	if err := os.Chmod(address, 0o600); err != nil {
		_ = listener.Close()
		_ = os.Remove(address)
		return nil, &ClientError{Kind: ErrorSecurity, Phase: "listen", Message: "protect Unix socket with mode 0600", Cause: err}
	}
	owned, err := os.Lstat(address)
	if err != nil {
		_ = listener.Close()
		_ = os.Remove(address)
		return nil, &ClientError{Kind: ErrorTransport, Phase: "listen", Message: "record owned Unix socket", Cause: err}
	}
	return &ownedUnixListener{UnixListener: listener, address: address, owned: owned}, nil
}

func wakeTransportListener(string) net.Conn { return nil }

func (l *ownedUnixListener) Close() error {
	closeErr := l.UnixListener.Close()
	current, err := os.Lstat(l.address)
	if err == nil && os.SameFile(l.owned, current) {
		if removeErr := os.Remove(l.address); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			return fmt.Errorf("remove owned Unix socket: %w", removeErr)
		}
	}
	if closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
		return closeErr
	}
	return nil
}

/*
 * transport_unix.go: Secure Unix listener ownership and stale-node handling.
 * - Probes an existing socket and unlinks it only after connection refusal proves staleness.
 * - Applies mode 0600 before returning a traffic-ready listener.
 * - Removes the node at shutdown only when it is still the exact filesystem object this listener created.
 */

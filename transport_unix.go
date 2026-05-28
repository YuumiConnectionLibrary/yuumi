//go:build !windows

package yuumi

import (
	"net"
	"time"
)

func dialTransport(pipeName string) (net.Conn, error) {
	address := ResolveTransportAddress(pipeName)
	return net.DialTimeout("unix", address, 5*time.Second)
}

func ResolveTransportAddress(pipeName string) string {
	return resolveTransportAddress(pipeName)
}

/*
 * transport_unix.go: Non-Windows transport dialer entry points.
 * - Connects to the resolved Unix domain socket with a bounded timeout.
 * - Exposes address resolution for callers and tests.
 */

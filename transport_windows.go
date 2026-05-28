//go:build windows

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
 * transport_windows.go: Windows transport dialer entry points.
 * - Connects using the resolved local socket address with timeout protection.
 * - Exposes address resolution for callers and tests.
 */

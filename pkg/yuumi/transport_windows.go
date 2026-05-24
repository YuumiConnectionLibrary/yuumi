//go:build windows

package yuumi

import (
	"net"
	"time"

	winio "github.com/Microsoft/go-winio"
)

func dialTransport(pipeName string) (net.Conn, error) {
	address := ResolveTransportAddress(pipeName)
	timeout := 5 * time.Second
	return winio.DialPipe(address, &timeout)
}

func ResolveTransportAddress(pipeName string) string {
	return `\\.\pipe\` + pipeName
}

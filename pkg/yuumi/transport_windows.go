//go:build windows

package yuumi

import (
	"net"
	"os"
	"path/filepath"
	"time"
)

func dialTransport(pipeName string) (net.Conn, error) {
	address := ResolveTransportAddress(pipeName)
	return net.DialTimeout("unix", address, 5*time.Second)
}

func ResolveTransportAddress(pipeName string) string {
	return filepath.Join(os.TempDir(), pipeName+".sock")
}

/* modificato: 2026-05-24 | fix DIV-001 | AF_UNIX Windows allineato a C++ | rimosso go-winio */

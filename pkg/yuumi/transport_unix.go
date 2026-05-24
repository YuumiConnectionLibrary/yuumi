//go:build !windows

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

//go:build windows

package yuumi

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/Microsoft/go-winio"
	"golang.org/x/sys/windows"
)

func platformTransportAddress(name string, token Token) (string, error) {
	return `\\.\pipe\yuumi-` + name + "-" + string(token), nil
}

func openTransportListener(address string) (net.Listener, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	probe, err := winio.DialPipeContext(ctx, address)
	if err == nil {
		_ = probe.Close()
		return nil, &ClientError{Kind: ErrorEndpointLive, Phase: "probe", Message: "canonical endpoint already has a live listener"}
	}
	if !errors.Is(err, windows.ERROR_FILE_NOT_FOUND) {
		return nil, &ClientError{Kind: ErrorEndpointLive, Phase: "probe", Message: "Named Pipe exists or is busy", Cause: err}
	}

	config, err := windowsPipeConfig()
	if err != nil {
		return nil, err
	}
	listener, err := winio.ListenPipe(address, config)
	if err != nil {
		return nil, &ClientError{Kind: ErrorTransport, Phase: "listen", Message: "open protected Named Pipe", Cause: err}
	}
	return listener, nil
}

func windowsPipeConfig() (*winio.PipeConfig, error) {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return nil, &ClientError{Kind: ErrorSecurity, Phase: "listen", Message: "read current Windows user SID", Cause: err}
	}
	return &winio.PipeConfig{
		SecurityDescriptor: "D:P(A;;GA;;;" + user.User.Sid.String() + ")",
		MessageMode:        false,
	}, nil
}

func wakeTransportListener(address string) net.Conn {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	conn, err := winio.DialPipeContext(ctx, address)
	if err != nil {
		return nil
	}
	return conn
}

/*
 * transport_windows.go: User-restricted byte-stream Named Pipe listener.
 * - Treats successful or busy probes as live and never attempts filesystem-style stale deletion.
 * - Gives Generic All only to the current process user through an explicit protected DACL.
 * - Relies on go-winio's FILE_PIPE_REJECT_REMOTE_CLIENTS creation flag before Accept can return traffic.
 */

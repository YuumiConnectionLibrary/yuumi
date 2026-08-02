//go:build linux

package yuumi

import (
	"fmt"
	"net"
	"syscall"
)

func verifyExpectedEnginePID(conn net.Conn, expected *uint32) error {
	if expected == nil {
		return nil
	}
	unixConn, ok := conn.(*net.UnixConn)
	if !ok {
		return &ClientError{Kind: ErrorSecurity, Phase: "peer_check", Message: "accepted connection is not a Unix socket"}
	}
	raw, err := unixConn.SyscallConn()
	if err != nil {
		return &ClientError{Kind: ErrorSecurity, Phase: "peer_check", Message: "access Unix socket credentials", Cause: err}
	}
	var credentials *syscall.Ucred
	var controlErr error
	if err := raw.Control(func(fd uintptr) {
		credentials, controlErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}); err != nil {
		return &ClientError{Kind: ErrorSecurity, Phase: "peer_check", Message: "inspect engine PID", Cause: err}
	}
	if controlErr != nil {
		return &ClientError{Kind: ErrorSecurity, Phase: "peer_check", Message: "inspect engine PID", Cause: controlErr}
	}
	if uint32(credentials.Pid) != *expected {
		return &ClientError{Kind: ErrorSecurity, Phase: "peer_check", Message: fmt.Sprintf("engine PID mismatch: got %d", credentials.Pid), Cause: NewError(ErrPidMismatch, "engine PID mismatch")}
	}
	return nil
}

//go:build darwin

package yuumi

import (
	"fmt"
	"net"

	"golang.org/x/sys/unix"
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
	var pid int
	var controlErr error
	if err := raw.Control(func(fd uintptr) {
		pid, controlErr = unix.GetsockoptInt(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERPID)
	}); err != nil {
		return &ClientError{Kind: ErrorSecurity, Phase: "peer_check", Message: "inspect engine PID", Cause: err}
	}
	if controlErr != nil {
		return &ClientError{Kind: ErrorSecurity, Phase: "peer_check", Message: "inspect engine PID", Cause: controlErr}
	}
	if uint32(pid) != *expected {
		return &ClientError{Kind: ErrorSecurity, Phase: "peer_check", Message: fmt.Sprintf("engine PID mismatch: got %d", pid), Cause: NewError(ErrPidMismatch, "engine PID mismatch")}
	}
	return nil
}

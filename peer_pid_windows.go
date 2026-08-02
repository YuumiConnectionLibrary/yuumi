//go:build windows

package yuumi

import (
	"fmt"
	"net"
	"unsafe"

	"golang.org/x/sys/windows"
)

var getNamedPipeClientProcessID = windows.NewLazySystemDLL("kernel32.dll").NewProc("GetNamedPipeClientProcessId")

func verifyExpectedEnginePID(conn net.Conn, expected *uint32) error {
	if expected == nil {
		return nil
	}
	withFD, ok := conn.(interface{ Fd() uintptr })
	if !ok {
		return &ClientError{Kind: ErrorSecurity, Phase: "peer_check", Message: "Named Pipe connection does not expose its handle"}
	}
	var pid uint32
	result, _, callErr := getNamedPipeClientProcessID.Call(withFD.Fd(), uintptr(unsafe.Pointer(&pid)))
	if result == 0 {
		return &ClientError{Kind: ErrorSecurity, Phase: "peer_check", Message: "inspect engine PID", Cause: callErr}
	}
	if pid != *expected {
		return &ClientError{Kind: ErrorSecurity, Phase: "peer_check", Message: fmt.Sprintf("engine PID mismatch: got %d", pid), Cause: NewError(ErrPidMismatch, "engine PID mismatch")}
	}
	return nil
}

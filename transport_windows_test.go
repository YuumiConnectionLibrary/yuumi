//go:build windows

package yuumi

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/Microsoft/go-winio"
	"golang.org/x/sys/windows"
)

func dialTestTransport(ctx context.Context, address string) (net.Conn, error) {
	return winio.DialPipeContext(ctx, address)
}

func TestCC003WindowsPipeSecurityAndByteStreamConfiguration(t *testing.T) {
	markCanonicalCases(t, "CC-003")
	config, err := windowsPipeConfig()
	if err != nil {
		t.Fatalf("windowsPipeConfig: %v", err)
	}
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatalf("GetTokenUser: %v", err)
	}
	want := "D:P(A;;GA;;;" + user.User.Sid.String() + ")"
	if config.SecurityDescriptor != want {
		t.Fatalf("security descriptor = %q, want %q", config.SecurityDescriptor, want)
	}
	if !strings.HasPrefix(config.SecurityDescriptor, "D:P") {
		t.Fatal("Named Pipe DACL is not protected")
	}
	if config.MessageMode {
		t.Fatal("Named Pipe must use byte-stream mode")
	}
}

/*
 * transport_test_windows.go: Current-user protected DACL and byte-stream Named Pipe configuration.
 * go-winio applies FILE_PIPE_REJECT_REMOTE_CLIENTS to every server handle it creates.
 */

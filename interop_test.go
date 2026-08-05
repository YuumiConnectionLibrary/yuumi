//go:build interop

package yuumi

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const interopTimeout = 20 * time.Second

var interopSequence atomic.Uint64

type interopCommand struct {
	Executable string   `json:"executable"`
	Arguments  []string `json:"arguments"`
	Engine     string   `json:"engine"`
}

type interopRun struct {
	t            *testing.T
	client       *Client
	command      *exec.Cmd
	stderr       strings.Builder
	done         chan error
	disconnected chan DisconnectEvent
	endpoint     string
}

type interopEvent struct {
	Event     string `json:"event"`
	Engine    string `json:"engine"`
	Size      int    `json:"size"`
	Kind      string `json:"kind"`
	Code      int    `json:"code"`
	Responder string `json:"responder"`
	Send      string `json:"send"`
}

func TestGoEngineInterop(t *testing.T) {
	command := loadInteropCommand(t)
	t.Run("session_payload_correlation_fragmentation_and_limit", func(t *testing.T) {
		run := startInteropRun(t, command, "standard", ListenOptions{
			Heartbeat:          HeartbeatOptions{Disabled: true},
			SupportedEncodings: []Encoding{EncodingJSON},
		})
		view := waitInteropConnected(t, run.client)
		if view.Encoding != EncodingJSON || view.Capabilities != CapabilityCorrelation || view.SessionID == "" {
			t.Fatalf("negotiation = %#v", view)
		}

		ctx, cancel := context.WithTimeout(context.Background(), interopTimeout)
		response, channel, err := run.client.Request(ctx, map[string]any{
			"op": "roundtrip", "opaque": []any{1, "two", true},
		}, ChannelCommand)
		cancel()
		if err != nil {
			t.Fatalf("correlated request: %v", err)
		}
		var correlated struct {
			Event  string `json:"event"`
			Engine string `json:"engine"`
			Opaque []any  `json:"opaque"`
		}
		if err := Decode(response, &correlated); err != nil || channel != ChannelData ||
			correlated.Event != "response" || correlated.Engine != command.Engine || len(correlated.Opaque) != 3 {
			t.Fatalf("correlated response channel=%d value=%#v decode=%v", channel, response, err)
		}
		uncorrelated := waitInteropEvent(t, run.client, "uncorrelated")
		if uncorrelated.Engine != command.Engine {
			t.Fatalf("uncorrelated engine = %q", uncorrelated.Engine)
		}

		body := []byte(`{"op":"fragmented","payload":"same-logical-payload"}`)
		writeFragmentedInteropFrame(t, run.client, body)
		fragmented := waitInteropEvent(t, run.client, "fragmented")
		if fragmented.Size != len("same-logical-payload") {
			t.Fatalf("fragmented size = %d", fragmented.Size)
		}

		limit := make([]byte, int(maxMessageSize))
		limit[0], limit[len(limit)-1] = '"', '"'
		for index := 1; index < len(limit)-1; index++ {
			limit[index] = 'x'
		}
		session := currentInteropSession(t, run.client)
		if err := run.client.submitFrame(session, limit, ChannelCommand, 0); err != nil {
			t.Fatalf("limit frame: %v", err)
		}
		atLimit := waitInteropEvent(t, run.client, "limit")
		if atLimit.Size != len(limit)-2 {
			t.Fatalf("decoded limit size = %d", atLimit.Size)
		}
		run.closeAndWait()
	})

	t.Run("heartbeat_progresses_during_slow_handler", func(t *testing.T) {
		run := startInteropRun(t, command, "slow", ListenOptions{
			Heartbeat: HeartbeatOptions{Interval: 50 * time.Millisecond, MissThreshold: 20},
		})
		waitInteropConnected(t, run.client)
		heartbeat := make(chan HeartbeatEvent, 1)
		run.client.OnHeartbeat(func(event HeartbeatEvent) {
			select {
			case heartbeat <- event:
			default:
			}
		})
		result := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), interopTimeout)
			defer cancel()
			_, _, err := run.client.Request(ctx, map[string]any{"op": "slow"}, ChannelCommand)
			result <- err
		}()
		select {
		case <-heartbeat:
		case <-time.After(2 * time.Second):
			t.Fatal("heartbeat did not progress during slow handler")
		}
		if err := <-result; err != nil {
			t.Fatalf("slow response: %v", err)
		}
		run.closeAndWait()
	})

	t.Run("queue_saturation_is_terminal", func(t *testing.T) {
		run := startInteropRun(t, command, "backpressure", ListenOptions{Heartbeat: HeartbeatOptions{Disabled: true}})
		waitInteropConnected(t, run.client)
		for index := 0; index < 5; index++ {
			if err := run.client.Send(map[string]any{"op": "hold", "index": index}, ChannelCommand); err != nil {
				break
			}
		}
		waitInteropDisconnected(t, run)
		if err := run.client.Close(); err != nil {
			t.Fatalf("close listener after backpressure: %v", err)
		}
		run.waitProcess()
		run.verifyEndpointReusable()
	})

	t.Run("disconnect_reconnect_epoch_and_stale_authority", func(t *testing.T) {
		run := startInteropRun(t, command, "reconnect", ListenOptions{Heartbeat: HeartbeatOptions{Disabled: true}})
		first := waitInteropConnected(t, run.client)
		capturedResult := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), interopTimeout)
			defer cancel()
			_, _, err := run.client.Request(ctx, map[string]any{"op": "capture"}, ChannelCommand)
			capturedResult <- err
		}()
		waitInteropEvent(t, run.client, "captured")
		currentInteropSession(t, run.client).terminate(DisconnectPeer, errors.New("interop client disconnect"))
		waitInteropDisconnected(t, run)
		if err := <-capturedResult; err == nil {
			t.Fatal("captured request unexpectedly survived client disconnect")
		}
		second := waitInteropConnected(t, run.client)
		if second.Epoch <= first.Epoch || second.SessionID == first.SessionID {
			t.Fatalf("replacement session first=%#v second=%#v", first, second)
		}
		stale := waitInteropEvent(t, run.client, "stale")
		if stale.Responder != "stale_epoch" || stale.Send != "protocol" {
			t.Fatalf("stale authority result = %#v", stale)
		}
		run.closeAndWait()
	})

	t.Run("timeout_fragment_stale_and_responder_reuse", func(t *testing.T) {
		run := startInteropRun(t, command, "errors", ListenOptions{Heartbeat: HeartbeatOptions{Disabled: true}})
		waitInteropConnected(t, run.client)
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		_, _, err := run.client.Request(ctx, map[string]any{"op": "no_response"}, ChannelCommand)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("request timeout = %v", err)
		}

		fragment := make([]byte, 4+len(`{"op":"fragmented"`))
		binary.BigEndian.PutUint32(fragment[:4], 77)
		copy(fragment[4:], `{"op":"fragmented"`)
		if err := run.client.submitFrame(currentInteropSession(t, run.client), fragment, ChannelCommand, flagFragment); err != nil {
			t.Fatalf("stale fragment: %v", err)
		}
		fragmentTimeout := waitInteropEvent(t, run.client, "fragment_timeout")
		if fragmentTimeout.Code != int(ErrFragmentTimeout) {
			t.Fatalf("fragment timeout = %#v", fragmentTimeout)
		}

		ctx, cancel = context.WithTimeout(context.Background(), interopTimeout)
		_, _, err = run.client.Request(ctx, map[string]any{"op": "reuse"}, ChannelCommand)
		cancel()
		if err != nil {
			t.Fatalf("first responder use: %v", err)
		}
		reused := waitInteropEvent(t, run.client, "responder_reuse")
		if reused.Kind == "" {
			t.Fatalf("responder reuse was not rejected: %#v", reused)
		}
		run.closeAndWait()
	})

	t.Run("oversized_declaration_is_rejected", func(t *testing.T) {
		run := startInteropRun(t, command, "oversize", ListenOptions{Heartbeat: HeartbeatOptions{Disabled: true}})
		waitInteropConnected(t, run.client)
		session := currentInteropSession(t, run.client)
		header := make([]byte, 6)
		binary.BigEndian.PutUint32(header[:4], maxMessageSize+1)
		header[4] = byte(ChannelCommand)
		if _, err := session.conn.Write(header); err != nil {
			t.Fatalf("oversized declaration write: %v", err)
		}
		waitInteropDisconnected(t, run)
		if err := run.client.Close(); err != nil {
			t.Fatalf("close listener after oversize: %v", err)
		}
		run.waitProcess()
		run.verifyEndpointReusable()
	})

	t.Run("engine_disconnect_is_observable", func(t *testing.T) {
		run := startInteropRun(t, command, "engine_disconnect", ListenOptions{Heartbeat: HeartbeatOptions{Disabled: true}})
		waitInteropConnected(t, run.client)
		ctx, cancel := context.WithTimeout(context.Background(), interopTimeout)
		_, _, err := run.client.Request(ctx, map[string]any{"op": "engine_close"}, ChannelCommand)
		cancel()
		if err != nil {
			t.Fatalf("engine close acknowledgement: %v", err)
		}
		waitInteropDisconnected(t, run)
		if err := run.client.Close(); err != nil {
			t.Fatalf("close listener after engine disconnect: %v", err)
		}
		run.waitProcess()
		run.verifyEndpointReusable()
	})
}

func loadInteropCommand(t *testing.T) interopCommand {
	t.Helper()
	raw := os.Getenv("YUUMI_INTEROP_COMMAND")
	if raw == "" {
		t.Fatal("YUUMI_INTEROP_COMMAND is required for interop-tagged tests")
	}
	var command interopCommand
	if err := json.Unmarshal([]byte(raw), &command); err != nil {
		t.Fatalf("decode YUUMI_INTEROP_COMMAND: %v", err)
	}
	if command.Executable == "" || command.Engine == "" {
		t.Fatalf("invalid YUUMI_INTEROP_COMMAND: %s", raw)
	}
	return command
}

func startInteropRun(t *testing.T, command interopCommand, scenario string, options ListenOptions) *interopRun {
	t.Helper()
	endpoint := fmt.Sprintf("interop-%d-%d", os.Getpid(), interopSequence.Add(1))
	tokenBytes := make([]byte, 16)
	if _, err := rand.Read(tokenBytes); err != nil {
		t.Fatalf("generate token: %v", err)
	}
	client, err := NewClient(Config{EndpointName: endpoint, Token: Token(hex.EncodeToString(tokenBytes)), Listen: options})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if err := client.Open(); err != nil {
		t.Fatalf("open client: %v", err)
	}
	run := &interopRun{
		t: t, client: client, done: make(chan error, 1),
		disconnected: make(chan DisconnectEvent, 2), endpoint: endpoint,
	}
	client.OnDisconnected(func(event DisconnectEvent) { run.disconnected <- event })
	cmd := exec.Command(command.Executable, command.Arguments...)
	cmd.Env = append(os.Environ(),
		"YUUMI_ENDPOINT_NAME="+endpoint,
		"YUUMI_TOKEN="+string(client.cfg.Token),
		"YUUMI_INTEROP_SCENARIO="+scenario,
		"YUUMI_INTEROP_ENGINE_NAME="+command.Engine,
	)
	cmd.Stderr = &run.stderr
	cmd.Stdout = &run.stderr
	if err := cmd.Start(); err != nil {
		_ = client.Close()
		t.Fatalf("start %s fixture: %v", command.Engine, err)
	}
	run.command = cmd
	go func() { run.done <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = client.Close()
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			select {
			case <-run.done:
			case <-time.After(2 * time.Second):
			}
		}
	})
	return run
}

func waitInteropConnected(t *testing.T, client *Client) SessionView {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), interopTimeout)
	defer cancel()
	view, err := client.WaitConnected(ctx)
	if err != nil {
		t.Fatalf("wait connected: %v", err)
	}
	return view
}

func waitInteropDisconnected(t *testing.T, run *interopRun) DisconnectEvent {
	t.Helper()
	select {
	case event := <-run.disconnected:
		return event
	case <-time.After(interopTimeout):
		t.Fatal("timed out waiting for disconnect")
		return DisconnectEvent{}
	}
}

func waitInteropEvent(t *testing.T, client *Client, expected string) interopEvent {
	t.Helper()
	deadline := time.After(interopTimeout)
	for {
		select {
		case message, ok := <-client.Messages():
			if !ok {
				t.Fatalf("message stream closed before %s", expected)
			}
			var event interopEvent
			if err := Decode(message.Data, &event); err == nil && event.Event == expected {
				return event
			}
		case <-deadline:
			t.Fatalf("timed out waiting for event %s", expected)
		}
	}
}

func currentInteropSession(t *testing.T, client *Client) *activeSession {
	t.Helper()
	session, err := client.currentSession()
	if err != nil {
		t.Fatalf("current session: %v", err)
	}
	return session
}

func writeFragmentedInteropFrame(t *testing.T, client *Client, body []byte) {
	t.Helper()
	session := currentInteropSession(t, client)
	cut := len(body) / 2
	first := make([]byte, 4+cut)
	last := make([]byte, 4+len(body)-cut)
	binary.BigEndian.PutUint32(first[:4], 41)
	binary.BigEndian.PutUint32(last[:4], 41)
	copy(first[4:], body[:cut])
	copy(last[4:], body[cut:])
	if err := client.submitFrame(session, first, ChannelCommand, flagFragment); err != nil {
		t.Fatalf("first fragment: %v", err)
	}
	if err := client.submitFrame(session, last, ChannelCommand, flagFragment|flagLastFragment); err != nil {
		t.Fatalf("last fragment: %v", err)
	}
}

func (run *interopRun) closeAndWait() {
	run.t.Helper()
	if err := run.client.Close(); err != nil {
		run.t.Fatalf("close client: %v", err)
	}
	run.waitProcess()
	run.verifyEndpointReusable()
}

func (run *interopRun) waitProcess() {
	run.t.Helper()
	select {
	case err := <-run.done:
		if err != nil {
			run.t.Fatalf("engine fixture failed: %v\n%s", err, run.stderr.String())
		}
	case <-time.After(interopTimeout):
		run.t.Fatalf("engine fixture did not exit\n%s", run.stderr.String())
	}
}

func (run *interopRun) verifyEndpointReusable() {
	run.t.Helper()
	probe, err := NewClient(Config{EndpointName: run.endpoint, Token: run.client.cfg.Token})
	if err != nil {
		run.t.Fatalf("create cleanup probe: %v", err)
	}
	if err := probe.Open(); err != nil {
		run.t.Fatalf("endpoint was not reusable after cleanup on %s/%s: %v", runtime.GOOS, runtime.GOARCH, err)
	}
	if err := probe.Close(); err != nil {
		run.t.Fatalf("close cleanup probe: %v", err)
	}
}

/*
The interop build tag keeps cross-repository process orchestration out of the
ordinary Go SDK suite. Every adapter supplies a real engine executable, while
this package-level test uses the real listener and limited raw-frame access for
faults that cannot be expressed through the public Client API. Tokens stay in
the child environment and are never included in diagnostics.
*/

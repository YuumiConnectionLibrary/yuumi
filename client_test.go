package yuumi

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

func TestNewClientValidatesCopiesAndHasNoTransportSideEffects(t *testing.T) {
	token := Token("000102030405060708090a0b0c0d0e0f")
	encodings := []Encoding{EncodingJSON}
	pid := uint32(os.Getpid())
	client, err := NewClient(Config{
		EndpointName: "validation",
		Token:        token,
		Listen: ListenOptions{
			SupportedEncodings: encodings,
			ExpectedEnginePID:  &pid,
		},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	encodings[0] = EncodingMsgPack
	pid = 0
	if client.cfg.Listen.SupportedEncodings[0] != EncodingJSON {
		t.Fatal("SupportedEncodings was not copied")
	}
	if *client.cfg.Listen.ExpectedEnginePID != uint32(os.Getpid()) {
		t.Fatal("ExpectedEnginePID was not copied")
	}
	if client.cfg.Listen.RequestTimeout != 30*time.Second || client.cfg.Listen.MessageBuffer != 64 || client.cfg.Listen.CallbackBuffer != 64 {
		t.Fatalf("zero-value defaults mismatch: %+v", client.cfg.Listen)
	}
	if _, err := os.Stat(client.address); !os.IsNotExist(err) {
		t.Fatalf("NewClient touched endpoint: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Close never-opened client: %v", err)
	}
}

func TestConfigurationAndCanonicalAddressVectors(t *testing.T) {
	tests := []struct {
		name   string
		token  Token
		digest string
	}{
		{name: "a", token: "000102030405060708090a0b0c0d0e0f", digest: "c3da2f7decb02b7a24e054711453a85c"},
		{name: "ABCDEFGHIJKLMNOPQRSTUVWXYZ012345", token: "f0e0d0c0b0a090807060504030201000", digest: "a9ce40da7198349aab024f107b698ef4"},
		{name: "a", token: "100102030405060708090a0b0c0d0e0f", digest: "8710f11234486007b59a4333c6f01736"},
	}
	for _, test := range tests {
		address, err := unixAddress("/tmp", test.name, test.token, 103)
		if err != nil {
			t.Fatalf("unixAddress(%q): %v", test.name, err)
		}
		want := "/tmp/yuumi-" + test.digest + ".sock"
		if address != want {
			t.Fatalf("unixAddress(%q) = %q, want %q", test.name, address, want)
		}
	}
	longest := "/private/var/folders/aa/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/T"
	if address, err := unixAddress(longest, "a", tests[0].token, 103); err != nil || len(address) != 103 {
		t.Fatalf("103-byte macOS address: len=%d err=%v", len(address), err)
	}
	tooLong := "/private/var/folders/aa/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/T"
	if _, err := unixAddress(tooLong, "a", tests[0].token, 103); err == nil {
		t.Fatal("104-byte macOS address was accepted")
	}

	invalid := []Config{
		{EndpointName: "", Token: tests[0].token},
		{EndpointName: "_a", Token: tests[0].token},
		{EndpointName: "a", Token: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
		{EndpointName: "a", Token: tests[0].token, Listen: ListenOptions{SupportedEncodings: []Encoding{}}},
		{EndpointName: "a", Token: tests[0].token, Listen: ListenOptions{SupportedEncodings: []Encoding{EncodingJSON, EncodingJSON}}},
		{EndpointName: "a", Token: tests[0].token, Listen: ListenOptions{DisabledCapabilities: 0x02}},
	}
	for index, cfg := range invalid {
		if _, err := NewClient(cfg); err == nil {
			t.Fatalf("invalid configuration %d was accepted", index)
		}
	}
}

func TestOpenHandshakeWaitConnectedAndSessionSnapshot(t *testing.T) {
	pid := uint32(os.Getpid())
	client := newConfiguredTestClient(t, ListenOptions{ExpectedEnginePID: &pid})
	if _, ok := client.Session(); ok {
		t.Fatal("new client reports a session")
	}
	if err := client.Open(); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer client.Close()

	engine := dialTestEngine(t, client)
	handshake, err := engineHandshake(engine, EncodingJSON, CapabilityCorrelation, "session-one")
	if err != nil {
		t.Fatalf("engine handshake: %v", err)
	}
	defer engine.Close()
	if len(handshake) != 16 || binary.BigEndian.Uint32(handshake[0:4]) != protocolMagic || binary.BigEndian.Uint32(handshake[4:8]) != ProtocolVersion {
		t.Fatalf("invalid handshake: %x", handshake)
	}
	if Encoding(handshake[12]) != encodingCaps || readCapabilities(handshake[13:16]) != CapabilityCorrelation {
		t.Fatalf("handshake offer mismatch: %x", handshake[12:16])
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	view, err := client.WaitConnected(ctx)
	if err != nil {
		t.Fatalf("WaitConnected: %v", err)
	}
	if view.SessionID != "session-one" || view.Epoch != 1 || view.Encoding != EncodingJSON || view.Capabilities != CapabilityCorrelation {
		t.Fatalf("session mismatch: %+v", view)
	}
	if snapshot, ok := client.Session(); !ok || snapshot != view {
		t.Fatalf("Session = %+v, %t", snapshot, ok)
	}
}

func TestInvalidCandidateThenValidCandidate(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{})
	defer client.Close()
	errorsCh := make(chan error, 2)
	client.OnError(func(err error) { errorsCh <- err })

	invalid := dialTestEngine(t, client)
	if _, err := readHandshake(invalid); err != nil {
		t.Fatalf("read invalid-candidate handshake: %v", err)
	}
	if _, err := invalid.Write([]byte{0x04, 0, 0, 0}); err != nil {
		t.Fatalf("write invalid ACK: %v", err)
	}
	_ = invalid.Close()
	select {
	case err := <-errorsCh:
		var clientErr *ClientError
		if !errors.As(err, &clientErr) || clientErr.Kind != ErrorEncoding {
			t.Fatalf("candidate diagnostic = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("invalid candidate diagnostic not delivered")
	}

	valid := dialTestEngine(t, client)
	defer valid.Close()
	if _, err := engineHandshake(valid, EncodingMsgPack, 0, "valid-after-invalid"); err != nil {
		t.Fatalf("valid handshake: %v", err)
	}
	view := waitConnected(t, client)
	if view.Epoch != 1 || view.SessionID != "valid-after-invalid" {
		t.Fatalf("invalid candidate consumed slot or epoch: %+v", view)
	}
}

func TestHandshakeRejectsEveryCandidateClass(t *testing.T) {
	tests := []struct {
		name       string
		advertised Capabilities
		engine     func(net.Conn) error
		wantKind   ErrorKind
	}{
		{
			name: "short ACK", wantKind: ErrorHandshake,
			engine: func(conn net.Conn) error {
				if _, err := readHandshake(conn); err != nil {
					return err
				}
				_, err := conn.Write([]byte{byte(EncodingJSON), 0})
				return err
			},
		},
		{
			name: "invalid encoding", wantKind: ErrorEncoding,
			engine: func(conn net.Conn) error {
				if _, err := readHandshake(conn); err != nil {
					return err
				}
				return writeAll(conn, []byte{0x04, 0, 0, 0})
			},
		},
		{
			name: "unadvertised capability", advertised: 0, wantKind: ErrorCapability,
			engine: func(conn net.Conn) error {
				if _, err := readHandshake(conn); err != nil {
					return err
				}
				return writeAll(conn, []byte{byte(EncodingJSON), 0, 0, 1})
			},
		},
		{
			name: "wrong assignment channel", wantKind: ErrorHandshake,
			engine: func(conn net.Conn) error {
				if _, err := readHandshake(conn); err != nil {
					return err
				}
				if err := writeAll(conn, []byte{byte(EncodingJSON), 0, 0, 0}); err != nil {
					return err
				}
				return writeJSONFrame(conn, map[string]any{"type": "session", "session_id": "wrong-channel"}, ChannelData, 0)
			},
		},
		{
			name: "malformed assignment", wantKind: ErrorHandshake,
			engine: func(conn net.Conn) error {
				if _, err := readHandshake(conn); err != nil {
					return err
				}
				if err := writeAll(conn, []byte{byte(EncodingJSON), 0, 0, 0}); err != nil {
					return err
				}
				return writeRawFrame(conn, []byte("{"), ChannelControl, 0)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			clientConn, engineConn := net.Pipe()
			engineDone := make(chan error, 1)
			go func() {
				defer engineConn.Close()
				engineDone <- test.engine(engineConn)
			}()
			_, err := performClientHandshake(clientConn, encodingCaps, test.advertised)
			_ = clientConn.Close()
			var clientErr *ClientError
			if !errors.As(err, &clientErr) || clientErr.Kind != test.wantKind {
				t.Fatalf("error = %v, want kind %s", err, test.wantKind)
			}
			if engineErr := <-engineDone; engineErr != nil {
				t.Fatalf("engine fixture: %v", engineErr)
			}
		})
	}
}

func TestExpectedEnginePIDMismatchRejectsBeforeHandshake(t *testing.T) {
	wrongPID := uint32(0)
	client := openConfiguredTestClient(t, ListenOptions{ExpectedEnginePID: &wrongPID})
	defer client.Close()
	errorsCh := make(chan error, 1)
	client.OnError(func(err error) { errorsCh <- err })
	engine := dialTestEngine(t, client)
	defer engine.Close()
	_ = engine.SetReadDeadline(time.Now().Add(time.Second))
	one := make([]byte, 1)
	if _, err := engine.Read(one); err == nil {
		t.Fatal("PID-mismatched candidate received handshake traffic")
	}
	select {
	case err := <-errorsCh:
		var clientErr *ClientError
		if !errors.As(err, &clientErr) || clientErr.Kind != ErrorSecurity {
			t.Fatalf("PID mismatch diagnostic = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("PID mismatch diagnostic not delivered")
	}
}

func TestSecondCandidateCannotReplaceEstablishedSession(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{})
	defer client.Close()
	first := connectTestEngine(t, client, EncodingJSON, 0, "primary")
	defer first.Close()
	view := waitConnected(t, client)

	second := dialTestEngine(t, client)
	defer second.Close()
	_ = second.SetReadDeadline(time.Now().Add(time.Second))
	one := make([]byte, 1)
	if _, err := second.Read(one); err == nil {
		t.Fatal("second candidate received a handshake")
	}
	current, ok := client.Session()
	if !ok || current != view {
		t.Fatalf("second candidate replaced session: %+v %t", current, ok)
	}
}

func TestDisconnectReturnsToListeningAndReplacesEpoch(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{})
	defer client.Close()
	disconnected := make(chan DisconnectEvent, 2)
	client.OnDisconnected(func(event DisconnectEvent) { disconnected <- event })

	first := connectTestEngine(t, client, EncodingJSON, CapabilityCorrelation, "one")
	firstView := waitConnected(t, client)
	_ = first.Close()
	select {
	case event := <-disconnected:
		if event.Session != firstView {
			t.Fatalf("disconnect session = %+v, want %+v", event.Session, firstView)
		}
	case <-time.After(time.Second):
		t.Fatal("disconnect callback not delivered")
	}

	second := connectTestEngine(t, client, EncodingMsgPack, 0, "two")
	defer second.Close()
	secondView := waitConnected(t, client)
	if secondView.Epoch != firstView.Epoch+1 || secondView.SessionID != "two" || secondView.Capabilities != 0 {
		t.Fatalf("replacement session = %+v", secondView)
	}
	client.fragmentMu.Lock()
	fragmentCount := len(client.fragments)
	client.fragmentMu.Unlock()
	if fragmentCount != 0 {
		t.Fatalf("fragment state survived replacement: %d", fragmentCount)
	}
}

func TestReplacementConnectedCallbackFollowsPriorDisconnected(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{})
	defer client.Close()
	connected := make(chan SessionView, 2)
	disconnectEntered := make(chan struct{})
	releaseDisconnect := make(chan struct{})
	client.OnConnected(func(view SessionView) { connected <- view })
	client.OnDisconnected(func(DisconnectEvent) {
		close(disconnectEntered)
		<-releaseDisconnect
	})

	first := connectTestEngine(t, client, EncodingJSON, 0, "ordered-one")
	if view := <-connected; view.SessionID != "ordered-one" {
		t.Fatalf("first connected callback = %+v", view)
	}
	_ = first.Close()
	select {
	case <-disconnectEntered:
	case <-time.After(time.Second):
		t.Fatal("disconnected callback did not start")
	}

	second := connectTestEngine(t, client, EncodingJSON, 0, "ordered-two")
	defer second.Close()
	waitConnected(t, client)
	select {
	case view := <-connected:
		t.Fatalf("replacement connected overlapped disconnected: %+v", view)
	case <-time.After(50 * time.Millisecond):
	}
	close(releaseDisconnect)
	select {
	case view := <-connected:
		if view.SessionID != "ordered-two" || view.Epoch != 2 {
			t.Fatalf("replacement connected callback = %+v", view)
		}
	case <-time.After(time.Second):
		t.Fatal("replacement connected callback not delivered")
	}
}

func TestLiveEndpointIsNotReplaced(t *testing.T) {
	token := mustToken(t)
	cfg := Config{EndpointName: "live-endpoint", Token: token}
	first, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient first: %v", err)
	}
	if err := first.Open(); err != nil {
		t.Fatalf("Open first: %v", err)
	}
	t.Cleanup(func() { _ = first.Close() })
	second, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient second: %v", err)
	}
	defer second.Close()
	var endpointLive *ClientError
	if err := second.Open(); !errors.As(err, &endpointLive) || endpointLive.Kind != ErrorEndpointLive {
		t.Fatalf("second Open = %v, want endpoint_live", err)
	}

	engine := connectTestEngine(t, first, EncodingJSON, 0, "still-listening")
	t.Cleanup(func() { _ = engine.Close() })
	if view := waitConnected(t, first); view.SessionID != "still-listening" {
		t.Fatalf("first listener stopped after live probe: %+v", view)
	}
	_ = engine.Close()
	if err := first.Close(); err != nil {
		t.Fatalf("Close first listener: %v", err)
	}
	if err := second.Open(); err != nil {
		t.Fatalf("Open retry after live endpoint released: %v", err)
	}
}

func TestMessageBackpressureTerminatesOnlyTheSession(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{MessageBuffer: 1, Heartbeat: HeartbeatOptions{Disabled: true}})
	defer client.Close()
	disconnected := make(chan DisconnectEvent, 1)
	client.OnDisconnected(func(event DisconnectEvent) { disconnected <- event })
	engine := connectTestEngine(t, client, EncodingJSON, 0, "backpressure")
	defer engine.Close()
	waitConnected(t, client)

	if err := writeJSONFrame(engine, map[string]any{"n": 1}, ChannelData, 0); err != nil {
		t.Fatalf("write first message: %v", err)
	}
	if err := writeJSONFrame(engine, map[string]any{"n": 2}, ChannelData, 0); err != nil {
		t.Fatalf("write second message: %v", err)
	}
	select {
	case event := <-disconnected:
		var backpressure *ClientError
		if event.Reason != DisconnectBackpressure || !errors.As(event.Err, &backpressure) || backpressure.Kind != ErrorBackpressure {
			t.Fatalf("disconnect = %+v", event)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("message backpressure did not terminate session")
	}
	message := <-client.Messages()
	if message.Epoch != 1 || message.Data.(map[string]any)["n"] != float64(1) {
		t.Fatalf("accepted message changed: %+v", message)
	}

	replacement := connectTestEngine(t, client, EncodingJSON, 0, "after-backpressure")
	defer replacement.Close()
	if view := waitConnected(t, client); view.Epoch != 2 {
		t.Fatalf("listener did not recover after backpressure: %+v", view)
	}
}

func TestHeartbeatAndPingProgressWhileCallbackIsSlow(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{Heartbeat: HeartbeatOptions{Interval: time.Hour}})
	defer client.Close()
	entered := make(chan struct{})
	release := make(chan struct{})
	client.OnHeartbeat(func(HeartbeatEvent) {
		close(entered)
		<-release
	})
	engine := connectTestEngine(t, client, EncodingJSON, 0, "slow-handler")
	defer engine.Close()
	waitConnected(t, client)
	if err := writeJSONFrame(engine, map[string]any{"type": "heartbeat", "ts": int64(1)}, ChannelControl, 0); err != nil {
		t.Fatalf("write heartbeat: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("heartbeat callback did not start")
	}
	if err := writeJSONFrame(engine, map[string]any{"type": "ping", "seq": uint32(7)}, ChannelControl, 0); err != nil {
		t.Fatalf("write ping: %v", err)
	}
	frame, err := readFrameWithTimeout(engine)
	if err != nil {
		t.Fatalf("read pong while callback blocked: %v", err)
	}
	var pong map[string]any
	if err := json.Unmarshal(frame.payload, &pong); err != nil || pong["type"] != "pong" || pong["seq"] != float64(7) {
		t.Fatalf("pong = %v, err=%v", pong, err)
	}
	close(release)
}

func TestCallbackBackpressureIsTerminalAndOrdered(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{CallbackBuffer: 1, Heartbeat: HeartbeatOptions{Interval: time.Hour}})
	defer client.Close()
	entered := make(chan struct{})
	release := make(chan struct{})
	disconnected := make(chan DisconnectEvent, 1)
	var once sync.Once
	client.OnHeartbeat(func(HeartbeatEvent) {
		once.Do(func() { close(entered) })
		<-release
	})
	client.OnDisconnected(func(event DisconnectEvent) { disconnected <- event })
	engine := connectTestEngine(t, client, EncodingJSON, 0, "callback-pressure")
	defer engine.Close()
	waitConnected(t, client)
	for index := 0; index < 3; index++ {
		if err := writeJSONFrame(engine, map[string]any{"type": "heartbeat", "ts": int64(index)}, ChannelControl, 0); err != nil {
			t.Fatalf("write heartbeat %d: %v", index, err)
		}
		if index == 0 {
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("first callback did not block")
			}
		}
	}
	select {
	case event := <-disconnected:
		t.Fatalf("disconnected overlapped blocked callback: %+v", event)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case event := <-disconnected:
		if event.Reason != DisconnectBackpressure {
			t.Fatalf("disconnect reason = %q", event.Reason)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("callback backpressure was not observable")
	}
}

func TestConcurrentRequestsAreCorrelatedAndDisconnectFailsPending(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{Heartbeat: HeartbeatOptions{Disabled: true}})
	defer client.Close()
	engine := connectTestEngine(t, client, EncodingJSON, CapabilityCorrelation, "requests")
	waitConnected(t, client)

	type result struct {
		data any
		err  error
	}
	results := make(chan result, 2)
	for index := 0; index < 2; index++ {
		value := index
		go func() {
			data, _, err := client.Request(context.Background(), map[string]any{"request": value}, ChannelCommand)
			results <- result{data: data, err: err}
		}()
	}
	frames := make([]rawFrame, 2)
	for index := range frames {
		frame, err := readFrameWithTimeout(engine)
		if err != nil {
			t.Fatalf("read request %d: %v", index, err)
		}
		frames[index] = frame
	}
	for index := len(frames) - 1; index >= 0; index-- {
		id := binary.BigEndian.Uint32(frames[index].payload[:4])
		body, _ := json.Marshal(map[string]any{"response": id})
		payload := make([]byte, 4+len(body))
		binary.BigEndian.PutUint32(payload[:4], id)
		copy(payload[4:], body)
		if err := writeRawFrame(engine, payload, ChannelData, flagCorrelated); err != nil {
			t.Fatalf("write response: %v", err)
		}
	}
	for index := 0; index < 2; index++ {
		if response := <-results; response.err != nil || response.data == nil {
			t.Fatalf("request result = %+v", response)
		}
	}

	pending := make(chan error, 1)
	go func() {
		_, _, err := client.Request(context.Background(), "pending", ChannelCommand)
		pending <- err
	}()
	if _, err := readFrameWithTimeout(engine); err != nil {
		t.Fatalf("read pending request: %v", err)
	}
	_ = engine.Close()
	select {
	case err := <-pending:
		var lost *SessionLostError
		var closed *ClientError
		lostSession := errors.As(err, &lost) && lost.Epoch == 1
		closedDuringWrite := errors.As(err, &closed) && closed.Kind == ErrorSessionClosed && closed.Epoch == 1
		if !lostSession && !closedDuringWrite {
			t.Fatalf("pending request error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("pending request was not failed on disconnect")
	}
}

func TestCloseUnblocksCandidateWaitsAndIsIdempotent(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{})
	candidate := dialTestEngine(t, client)
	defer candidate.Close()
	if _, err := readHandshake(candidate); err != nil {
		t.Fatalf("read candidate handshake: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- client.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not unblock candidate handshake")
	}
	if err := client.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := client.WaitConnected(ctx); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("WaitConnected after Close = %v", err)
	}
	if err := client.Open(); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("Open after Close = %v", err)
	}
	if _, ok := <-client.Messages(); ok {
		t.Fatal("Messages remained open after Close")
	}
}

func TestCloseFromCallbackDoesNotDeadlock(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{})
	callbackReturned := make(chan error, 1)
	client.OnConnected(func(SessionView) {
		callbackReturned <- client.Close()
	})
	engine := connectTestEngine(t, client, EncodingJSON, 0, "close-from-callback")
	defer engine.Close()
	select {
	case err := <-callbackReturned:
		if err != nil {
			t.Fatalf("Close from callback: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close from callback deadlocked")
	}
	select {
	case <-client.doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("callback-initiated Close did not finish cleanup")
	}
}

func TestCallbackPanicIsReportedAsApplicationError(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{})
	defer client.Close()
	errorsCh := make(chan error, 1)
	client.OnError(func(err error) { errorsCh <- err })
	client.OnConnected(func(SessionView) { panic("callback failure") })
	engine := connectTestEngine(t, client, EncodingJSON, 0, "panic-callback")
	defer engine.Close()
	select {
	case err := <-errorsCh:
		var clientErr *ClientError
		if !errors.As(err, &clientErr) || clientErr.Kind != ErrorApplication || clientErr.Epoch != 1 {
			t.Fatalf("callback panic diagnostic = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("callback panic was not reported")
	}
}

func TestOpenStateAndDecode(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{})
	if err := client.Open(); err == nil {
		t.Fatal("second Open succeeded")
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	type payload struct {
		Name string `json:"name"`
	}
	var decoded payload
	if err := Decode(map[string]any{"name": "yuumi"}, &decoded); err != nil || decoded.Name != "yuumi" {
		t.Fatalf("Decode = %+v, %v", decoded, err)
	}
	if err := Decode("value", nil); err == nil {
		t.Fatal("Decode accepted nil destination")
	}
}

func newConfiguredTestClient(t *testing.T, options ListenOptions) *Client {
	t.Helper()
	client, err := NewClient(Config{EndpointName: "test", Token: mustToken(t), Listen: options})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client
}

func openConfiguredTestClient(t *testing.T, options ListenOptions) *Client {
	t.Helper()
	client := newConfiguredTestClient(t, options)
	if err := client.Open(); err != nil {
		t.Fatalf("Open: %v", err)
	}
	return client
}

func mustToken(t *testing.T) Token {
	t.Helper()
	token, err := GenerateToken()
	if err != nil {
		t.Fatalf("GenerateToken: %v", err)
	}
	return token
}

func dialTestEngine(t *testing.T, client *Client) net.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := dialTestTransport(ctx, client.address)
	if err != nil {
		t.Fatalf("dial listener: %v", err)
	}
	return conn
}

func connectTestEngine(t *testing.T, client *Client, encoding Encoding, capabilities Capabilities, sessionID string) net.Conn {
	t.Helper()
	conn := dialTestEngine(t, client)
	if _, err := engineHandshake(conn, encoding, capabilities, sessionID); err != nil {
		_ = conn.Close()
		t.Fatalf("engine handshake: %v", err)
	}
	return conn
}

func engineHandshake(conn net.Conn, encoding Encoding, capabilities Capabilities, sessionID string) ([]byte, error) {
	handshake, err := readHandshake(conn)
	if err != nil {
		return nil, err
	}
	ack := make([]byte, 4)
	ack[0] = byte(encoding)
	putCapabilities(ack[1:4], capabilities)
	if err := writeAll(conn, ack); err != nil {
		return nil, err
	}
	body, err := json.Marshal(map[string]any{"type": "session", "session_id": sessionID})
	if err != nil {
		return nil, err
	}
	if err := writeRawFrame(conn, body, ChannelControl, 0); err != nil {
		return nil, err
	}
	return handshake, nil
}

func readHandshake(conn net.Conn) ([]byte, error) {
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return nil, err
	}
	handshake := make([]byte, 16)
	_, err := io.ReadFull(conn, handshake)
	_ = conn.SetReadDeadline(time.Time{})
	return handshake, err
}

func waitConnected(t *testing.T, client *Client) SessionView {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	view, err := client.WaitConnected(ctx)
	if err != nil {
		t.Fatalf("WaitConnected: %v", err)
	}
	return view
}

func writeJSONFrame(conn net.Conn, data any, channel Channel, flags byte) error {
	body, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return writeRawFrame(conn, body, channel, flags)
}

func readFrameWithTimeout(conn net.Conn) (rawFrame, error) {
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return rawFrame{}, err
	}
	frame, err := readRawFrame(conn)
	_ = conn.SetReadDeadline(time.Time{})
	return frame, err
}

/*
 * client_test.go: Listener API, admission, isolation, backpressure, correlation, and teardown coverage.
 * - Uses a private in-package engine dialer so no non-Go client surface is introduced.
 * - Exercises real platform transports for every lifecycle test rather than substituting TCP or process policy.
 * - Verifies invalid and additional candidates, replacement epochs, slow callbacks, bounded queues, and pending cleanup.
 */

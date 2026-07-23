package yuumi

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestGenerateTokenAndAddress(t *testing.T) {
	token, err := GenerateToken()
	if err != nil {
		t.Fatalf("GenerateToken: %v", err)
	}
	if len(token) != 32 || !tokenPattern.MatchString(string(token)) {
		t.Fatalf("invalid generated token %q", token)
	}

	address, err := resolveTransportAddress("shell_1", token)
	if err != nil {
		t.Fatalf("resolveTransportAddress: %v", err)
	}
	stem := "yuumi-shell_1-" + string(token)
	if runtime.GOOS == "windows" {
		if address != `\\.\pipe\`+stem {
			t.Fatalf("Named Pipe mismatch: got %q", address)
		}
	} else if !strings.HasSuffix(address, stem+".sock") {
		t.Fatalf("Unix socket mismatch: got %q", address)
	}
}

func TestInvalidConfigurationFailsBeforeTransport(t *testing.T) {
	token := Token("0123456789abcdef0123456789abcdef")
	_, err := Connect("bad name", token)
	var configurationError *ConfigurationError
	if !errors.As(err, &configurationError) || configurationError.Field != "name" {
		t.Fatalf("expected name ConfigurationError, got %v", err)
	}

	_, err = Connect("valid", token, ConnectOptions{RequestTimeout: -time.Second})
	if !errors.As(err, &configurationError) || configurationError.Field != "RequestTimeout" {
		t.Fatalf("expected RequestTimeout ConfigurationError, got %v", err)
	}
}

func TestConnectOptionsZeroValue(t *testing.T) {
	options, err := normalizeConnectOptions(nil)
	if err != nil {
		t.Fatalf("normalizeConnectOptions: %v", err)
	}
	if options.Heartbeat.Disabled {
		t.Fatal("zero-value heartbeat must remain active")
	}
	if options.Heartbeat.Interval != 30*time.Second || options.Heartbeat.MissThreshold != 3 {
		t.Fatalf("unexpected heartbeat defaults: %+v", options.Heartbeat)
	}
	if options.RequestTimeout != 30*time.Second || options.MessageBuffer != 64 {
		t.Fatalf("unexpected client defaults: %+v", options)
	}
}

func TestHandshakeNegotiatesCapabilitiesAndSession(t *testing.T) {
	clientConn, engineConn := net.Pipe()
	defer engineConn.Close()

	engineDone := make(chan error, 1)
	go func() {
		handshake := make([]byte, 16)
		if _, err := io.ReadFull(engineConn, handshake); err != nil {
			engineDone <- err
			return
		}
		if binary.BigEndian.Uint32(handshake[0:4]) != protocolMagic {
			engineDone <- errors.New("magic mismatch")
			return
		}
		if binary.BigEndian.Uint32(handshake[4:8]) != ProtocolVersion {
			engineDone <- errors.New("version mismatch")
			return
		}
		if handshake[12] != byte(encodingCaps) || readCapabilities(handshake[13:16]) != CapabilityCorrelation {
			engineDone <- errors.New("client advertisement mismatch")
			return
		}
		if err := writeAll(engineConn, []byte{byte(EncodingJSON), 0, 0, 1}); err != nil {
			engineDone <- err
			return
		}
		body, _ := json.Marshal(map[string]any{"type": "session", "session_id": "session-0001"})
		engineDone <- writeRawFrame(engineConn, body, ChannelControl, 0)
	}()

	session, err := performClientHandshake(clientConn)
	if err != nil {
		t.Fatalf("performClientHandshake: %v", err)
	}
	defer session.conn.Close()
	if session.encoding != EncodingJSON || session.capabilities != CapabilityCorrelation || session.sessionID != "session-0001" {
		t.Fatalf("unexpected session: %+v", session)
	}
	if err := <-engineDone; err != nil {
		t.Fatalf("engine handshake: %v", err)
	}
}

func TestHandshakeRejectsUnadvertisedCapability(t *testing.T) {
	clientConn, engineConn := net.Pipe()
	defer engineConn.Close()

	go func() {
		handshake := make([]byte, 16)
		_, _ = io.ReadFull(engineConn, handshake)
		_ = writeAll(engineConn, []byte{byte(EncodingJSON), 0, 0, 2})
	}()

	_, err := performClientHandshake(clientConn)
	var protocolError *Error
	if !errors.As(err, &protocolError) || protocolError.Code != ErrProtocolViolation {
		t.Fatalf("expected protocol violation, got %v", err)
	}
}

func TestConcurrentRequestsReceiveOnlyTheirResponses(t *testing.T) {
	clientConn, engineConn := net.Pipe()
	client := newTestClient(t, clientConn, EncodingJSON, CapabilityCorrelation, ConnectOptions{})
	defer client.Close()
	defer engineConn.Close()

	type requestOutcome struct {
		name string
		data any
		err  error
	}
	outcomes := make(chan requestOutcome, 2)
	for _, name := range []string{"first", "second"} {
		name := name
		go func() {
			data, channel, err := client.Request(context.Background(), map[string]any{"name": name}, ChannelCommand)
			if err == nil && channel != ChannelData {
				err = errors.New("response channel mismatch")
			}
			outcomes <- requestOutcome{name: name, data: data, err: err}
		}()
	}

	correlations := make(map[string]uint32)
	for range 2 {
		frame := mustReadRawFrame(t, engineConn)
		if frame.flags != flagCorrelated || frame.channel != ChannelCommand || len(frame.payload) < 4 {
			t.Fatalf("invalid correlated request frame: %+v", frame)
		}
		correlationID := binary.BigEndian.Uint32(frame.payload[0:4])
		var payload map[string]any
		if err := json.Unmarshal(frame.payload[4:], &payload); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		correlations[payload["name"].(string)] = correlationID
	}

	writeCorrelatedJSON(t, engineConn, correlations["second"], map[string]any{"owner": "second"})
	writeCorrelatedJSON(t, engineConn, correlations["first"], map[string]any{"owner": "first"})

	for range 2 {
		outcome := <-outcomes
		if outcome.err != nil {
			t.Fatalf("Request(%s): %v", outcome.name, outcome.err)
		}
		payload := outcome.data.(map[string]any)
		if payload["owner"] != outcome.name {
			t.Fatalf("response crossed requests: request=%s payload=%v", outcome.name, payload)
		}
	}
	select {
	case message := <-client.Messages():
		t.Fatalf("correlated response leaked to Messages: %+v", message)
	case <-time.After(30 * time.Millisecond):
	}
}

func TestRequestFailsBeforeSendWithoutCorrelation(t *testing.T) {
	clientConn, engineConn := net.Pipe()
	client := newTestClient(t, clientConn, EncodingJSON, 0, ConnectOptions{})
	defer client.Close()
	defer engineConn.Close()

	_, _, err := client.Request(context.Background(), map[string]any{"action": "nope"}, ChannelCommand)
	var capabilityError *CorrelationUnavailableError
	if !errors.As(err, &capabilityError) {
		t.Fatalf("expected CorrelationUnavailableError, got %v", err)
	}

	_ = engineConn.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
	buffer := make([]byte, 1)
	if _, readErr := engineConn.Read(buffer); readErr == nil {
		t.Fatal("Request wrote bytes without CAP_CORRELATION")
	}
}

func TestRequestTimeoutDiscardsLateResponse(t *testing.T) {
	clientConn, engineConn := net.Pipe()
	client := newTestClient(t, clientConn, EncodingJSON, CapabilityCorrelation, ConnectOptions{RequestTimeout: 20 * time.Millisecond})
	defer client.Close()
	defer engineConn.Close()

	result := make(chan error, 1)
	go func() {
		_, _, err := client.Request(context.Background(), map[string]any{"action": "slow"}, ChannelCommand)
		result <- err
	}()
	request := mustReadRawFrame(t, engineConn)
	correlationID := binary.BigEndian.Uint32(request.payload[0:4])

	var timeoutError *RequestTimeoutError
	if err := <-result; !errors.As(err, &timeoutError) {
		t.Fatalf("expected RequestTimeoutError, got %v", err)
	}
	writeCorrelatedJSON(t, engineConn, correlationID, map[string]any{"late": true})
	writeJSONFrame(t, engineConn, map[string]any{"unsolicited": true}, ChannelData, 0)

	select {
	case message := <-client.Messages():
		payload := message.Data.(map[string]any)
		if payload["unsolicited"] != true || payload["late"] != nil {
			t.Fatalf("late response was misrouted: %+v", message)
		}
	case <-time.After(time.Second):
		t.Fatal("unsolicited message was not delivered")
	}
}

func TestPendingRequestFailsWhenSessionIsLost(t *testing.T) {
	clientConn, engineConn := net.Pipe()
	client := newTestClient(t, clientConn, EncodingJSON, CapabilityCorrelation, ConnectOptions{})

	result := make(chan error, 1)
	go func() {
		_, _, err := client.Request(context.Background(), map[string]any{"action": "pending"}, ChannelCommand)
		result <- err
	}()
	_ = mustReadRawFrame(t, engineConn)
	_ = engineConn.Close()

	select {
	case err := <-result:
		var sessionLost *SessionLostError
		if !errors.As(err, &sessionLost) || sessionLost.SessionID != "session-test" {
			t.Fatalf("expected session-test SessionLostError, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("pending request did not fail on session loss")
	}
	_ = client.Close()
}

func TestReconnectCreatesNewSessionAndEpoch(t *testing.T) {
	token, err := GenerateToken()
	if err != nil {
		t.Fatalf("GenerateToken: %v", err)
	}
	address, err := resolveTransportAddress("reconnect", token)
	if err != nil {
		t.Fatalf("resolveTransportAddress: %v", err)
	}
	listener, cleanup := startTestListener(t, address)
	defer cleanup()

	firstReady := make(chan net.Conn, 1)
	engineDone := make(chan error, 1)
	go func() {
		first, err := listener.Accept()
		if err != nil {
			engineDone <- err
			return
		}
		if err := acceptTestHandshake(first, "session-one", CapabilityCorrelation); err != nil {
			engineDone <- err
			return
		}
		firstReady <- first

		second, err := listener.Accept()
		if err != nil {
			engineDone <- err
			return
		}
		if err := acceptTestHandshake(second, "session-two", CapabilityCorrelation); err != nil {
			engineDone <- err
			return
		}
		<-time.After(100 * time.Millisecond)
		_ = second.Close()
		engineDone <- nil
	}()

	client, err := Connect("reconnect", token, ConnectOptions{
		Reconnect: ReconnectPolicy{MaxAttempts: 3, InitialDelay: 10 * time.Millisecond, MaxDelay: 20 * time.Millisecond},
		Heartbeat: HeartbeatOptions{Disabled: true},
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer client.Close()
	if client.SessionID() != "session-one" || client.Epoch() != 0 {
		t.Fatalf("unexpected initial session: id=%q epoch=%d", client.SessionID(), client.Epoch())
	}

	reconnected := make(chan struct {
		sessionID string
		epoch     uint64
	}, 1)
	client.OnReconnect(func(sessionID string, epoch uint64) {
		reconnected <- struct {
			sessionID string
			epoch     uint64
		}{sessionID: sessionID, epoch: epoch}
	})
	client.fragmentMu.Lock()
	client.fragments[7] = &fragmentState{channel: ChannelData, updatedAt: time.Now(), data: []byte("old")}
	client.fragmentChannels[ChannelData] = 7
	client.fragmentMu.Unlock()

	first := <-firstReady
	_ = first.Close()
	select {
	case event := <-reconnected:
		if event.sessionID != "session-two" || event.epoch != 1 {
			t.Fatalf("unexpected reconnect event: %+v", event)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnReconnect was not invoked")
	}
	if client.SessionID() != "session-two" || client.Epoch() != 1 || client.NegotiatedCapabilities() != CapabilityCorrelation {
		t.Fatalf("replacement state mismatch: id=%q epoch=%d caps=%#x", client.SessionID(), client.Epoch(), client.NegotiatedCapabilities())
	}
	client.fragmentMu.Lock()
	fragmentCount := len(client.fragments)
	client.fragmentMu.Unlock()
	if fragmentCount != 0 {
		t.Fatalf("old fragment state survived reconnect: %d entries", fragmentCount)
	}
	if err := <-engineDone; err != nil {
		t.Fatalf("engine loop: %v", err)
	}
}

func TestMessageOverflowIsReportedWithoutBlocking(t *testing.T) {
	clientConn, engineConn := net.Pipe()
	client := newTestClient(t, clientConn, EncodingJSON, 0, ConnectOptions{MessageBuffer: 1})
	defer client.Close()
	defer engineConn.Close()

	errorsCh := make(chan error, 1)
	client.OnError(func(err error) { errorsCh <- err })
	writeJSONFrame(t, engineConn, map[string]any{"index": 1}, ChannelData, 0)
	writeJSONFrame(t, engineConn, map[string]any{"index": 2}, ChannelData, 0)

	select {
	case err := <-errorsCh:
		var dropped *MessageDroppedError
		if !errors.As(err, &dropped) {
			t.Fatalf("expected MessageDroppedError, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("buffer overflow was not reported")
	}

	message := <-client.Messages()
	if message.Data.(map[string]any)["index"] != float64(1) {
		t.Fatalf("buffered message changed: %+v", message)
	}
}

func TestHeartbeatUsesOnlyLifecycleCallback(t *testing.T) {
	clientConn, engineConn := net.Pipe()
	client := newTestClient(t, clientConn, EncodingMsgPack, 0, ConnectOptions{})
	defer client.Close()
	defer engineConn.Close()

	heartbeats := make(chan int64, 1)
	client.OnHeartbeat(func(timestamp int64) { heartbeats <- timestamp })
	writeJSONFrame(t, engineConn, map[string]any{"type": "heartbeat", "ts": int64(1748558400000)}, ChannelControl, 0)

	select {
	case timestamp := <-heartbeats:
		if timestamp != 1748558400000 {
			t.Fatalf("heartbeat timestamp mismatch: %d", timestamp)
		}
	case <-time.After(time.Second):
		t.Fatal("heartbeat callback was not invoked")
	}
	select {
	case message := <-client.Messages():
		t.Fatalf("heartbeat leaked to Messages: %+v", message)
	case <-time.After(30 * time.Millisecond):
	}
}

func TestDecodeSupportsObjectsArraysAndScalars(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}
	var object payload
	if err := Decode(map[string]any{"name": "yuumi"}, &object); err != nil || object.Name != "yuumi" {
		t.Fatalf("Decode object: value=%+v err=%v", object, err)
	}
	var array []int
	if err := Decode([]any{1, 2, 3}, &array); err != nil || len(array) != 3 {
		t.Fatalf("Decode array: value=%+v err=%v", array, err)
	}
	var scalar string
	if err := Decode("ready", &scalar); err != nil || scalar != "ready" {
		t.Fatalf("Decode scalar: value=%q err=%v", scalar, err)
	}
}

func newTestClient(t *testing.T, conn net.Conn, encoding Encoding, capabilities Capabilities, options ConnectOptions) *Client {
	t.Helper()
	options.Heartbeat.Disabled = true
	normalized, err := normalizeConnectOptions([]ConnectOptions{options})
	if err != nil {
		t.Fatalf("normalize test options: %v", err)
	}
	session := &sessionConnection{conn: conn, encoding: encoding, capabilities: capabilities, sessionID: "session-test"}
	client := &Client{
		options:          normalized,
		conn:             conn,
		encoding:         encoding,
		capabilities:     capabilities,
		sessionID:        session.sessionID,
		connected:        true,
		pending:          make(map[uint32]pendingRequest),
		fragments:        make(map[uint32]*fragmentState),
		fragmentChannels: make(map[Channel]uint32),
		messages:         make(chan Message, normalized.MessageBuffer),
		stopCh:           make(chan struct{}),
		doneCh:           make(chan struct{}),
	}
	client.lastReceivedNS.Store(time.Now().UnixNano())
	go client.dispatchLoop(session)
	return client
}

func mustReadRawFrame(t *testing.T, conn net.Conn) rawFrame {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	frame, err := readRawFrame(conn)
	if err != nil {
		t.Fatalf("read raw frame: %v", err)
	}
	_ = conn.SetReadDeadline(time.Time{})
	return frame
}

func writeCorrelatedJSON(t *testing.T, conn net.Conn, correlationID uint32, data any) {
	t.Helper()
	body, err := json.Marshal(data)
	if err != nil {
		t.Fatalf("marshal correlated JSON: %v", err)
	}
	payload := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(payload[0:4], correlationID)
	copy(payload[4:], body)
	if err := writeRawFrame(conn, payload, ChannelData, flagCorrelated); err != nil {
		t.Fatalf("write correlated JSON: %v", err)
	}
}

func writeJSONFrame(t *testing.T, conn net.Conn, data any, channel Channel, flags byte) {
	t.Helper()
	body, err := json.Marshal(data)
	if err != nil {
		t.Fatalf("marshal JSON: %v", err)
	}
	if err := writeRawFrame(conn, body, channel, flags); err != nil {
		t.Fatalf("write JSON frame: %v", err)
	}
}

func acceptTestHandshake(conn net.Conn, sessionID string, capabilities Capabilities) error {
	handshake := make([]byte, 16)
	if _, err := io.ReadFull(conn, handshake); err != nil {
		return err
	}
	if binary.BigEndian.Uint32(handshake[0:4]) != protocolMagic || binary.BigEndian.Uint32(handshake[4:8]) != ProtocolVersion {
		return errors.New("invalid test handshake")
	}
	ack := make([]byte, 4)
	ack[0] = byte(EncodingJSON)
	putCapabilities(ack[1:4], capabilities)
	if err := writeAll(conn, ack); err != nil {
		return err
	}
	body, err := json.Marshal(map[string]any{"type": "session", "session_id": sessionID})
	if err != nil {
		return err
	}
	return writeRawFrame(conn, body, ChannelControl, 0)
}

/*
 * client_test.go: Client API contract tests using in-memory full-duplex sessions.
 * - Covers token/address rules, defaults, handshake negotiation, concurrent correlation, timeout, and session loss.
 * - Proves correlated replies, unsolicited messages, and lifecycle callbacks never overlap.
 * - Verifies buffer overflow remains observable without blocking the protocol reader.
 */

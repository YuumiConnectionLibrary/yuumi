package yuumi

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCC010CanonicalVectorAnnotationsMatchBinary(t *testing.T) {
	markCanonicalCases(t, "CC-010")
	vectorRoot := specVectorRoot(t)
	annotations, err := filepath.Glob(filepath.Join(vectorRoot, "*.json"))
	if err != nil {
		t.Fatalf("list annotations: %v", err)
	}
	if len(annotations) == 0 {
		t.Fatal("no canonical vector annotations found")
	}

	for _, annotationPath := range annotations {
		name := filepath.Base(annotationPath)
		t.Run(name, func(t *testing.T) {
			var annotation struct {
				Packet struct {
					Hex string `json:"hex"`
				} `json:"packet"`
			}
			contents, err := os.ReadFile(annotationPath)
			if err != nil {
				t.Fatalf("read annotation: %v", err)
			}
			if err := json.Unmarshal(contents, &annotation); err != nil {
				t.Fatalf("decode annotation: %v", err)
			}
			if annotation.Packet.Hex == "" {
				return
			}
			expected, err := hex.DecodeString(annotation.Packet.Hex)
			if err != nil {
				t.Fatalf("decode annotated hex: %v", err)
			}
			binaryPath := annotationPath[:len(annotationPath)-len(filepath.Ext(annotationPath))] + ".bin"
			actual, err := os.ReadFile(binaryPath)
			if err != nil {
				t.Fatalf("read binary vector: %v", err)
			}
			if !bytes.Equal(actual, expected) {
				t.Fatalf("binary differs from annotated hex")
			}
		})
	}
}

func TestCC008CanonicalHandshakeVectors(t *testing.T) {
	tests := []struct {
		name         string
		capabilities Capabilities
	}{
		{name: "handshake_valid.bin", capabilities: 0},
		{name: "handshake_cap_correlation.bin", capabilities: CapabilityCorrelation},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			actual := buildHandshakePacket(1234, test.capabilities)
			expected := readSpecVector(t, test.name)
			if !bytes.Equal(actual, expected) {
				t.Fatalf("handshake mismatch: got %X want %X", actual, expected)
			}
		})
	}
}

func TestCC009CanonicalACKVectors(t *testing.T) {
	tests := []struct {
		name                   string
		advertisedCapabilities Capabilities
		wantEncoding           Encoding
		wantCapabilities       Capabilities
		wantError              bool
	}{
		{name: "ack_json.bin", advertisedCapabilities: CapabilityCorrelation, wantEncoding: EncodingJSON},
		{name: "ack_msgpack.bin", advertisedCapabilities: CapabilityCorrelation, wantEncoding: EncodingMsgPack},
		{name: "ack_cap_correlation.bin", advertisedCapabilities: CapabilityCorrelation, wantEncoding: EncodingJSON, wantCapabilities: CapabilityCorrelation},
		{name: "ack_capabilities_none.bin", advertisedCapabilities: CapabilityCorrelation, wantEncoding: EncodingJSON},
		{name: "ack_unadvertised_capability.bin", advertisedCapabilities: 0, wantError: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			encoding, capabilities, err := validateACK(readSpecVector(t, test.name), encodingCaps, test.advertisedCapabilities)
			if test.wantError {
				var protocolError *Error
				if !errors.As(err, &protocolError) || protocolError.Code != ErrProtocolViolation {
					t.Fatalf("expected ACK protocol violation, got %v", err)
				}
				return
			}
			if err != nil || encoding != test.wantEncoding || capabilities != test.wantCapabilities {
				t.Fatalf("ACK result: encoding=%#x capabilities=%#x err=%v", encoding, capabilities, err)
			}
		})
	}
}

func TestCC006CanonicalEmptySessionIsRejected(t *testing.T) {
	clientConn, engineConn := net.Pipe()
	defer engineConn.Close()
	ack := readSpecVector(t, "ack_json.bin")
	session := readSpecVector(t, "control_session_empty_id.bin")
	go func() {
		handshake := make([]byte, 16)
		_, _ = io.ReadFull(engineConn, handshake)
		_, _ = engineConn.Write(ack)
		_, _ = engineConn.Write(session)
	}()

	_, err := performClientHandshake(clientConn, encodingCaps, clientCapabilities)
	var protocolError *Error
	if !errors.As(err, &protocolError) || protocolError.Code != ErrProtocolViolation {
		t.Fatalf("expected empty-session protocol violation, got %v", err)
	}
}

func TestCC011CanonicalCorrelatedResponseVector(t *testing.T) {
	frame := readVectorFrame(t, "frame_correlated_response.bin")
	message, fragmentID, payload, err := decodeFramePayload(frame, EncodingJSON, CapabilityCorrelation)
	if err != nil {
		t.Fatalf("decodeFramePayload: %v", err)
	}
	if fragmentID != 0 || !message.correlated || message.correlationID != 42 || message.channel != ChannelData {
		t.Fatalf("unexpected correlation fields: message=%+v fragment=%d", message, fragmentID)
	}
	decoded, err := decodePayload(payload, EncodingJSON)
	if err != nil {
		t.Fatalf("decode correlated data: %v", err)
	}
	if decoded.(map[string]any)["ok"] != true {
		t.Fatalf("unexpected correlated payload: %v", decoded)
	}
}

func TestCC011CanonicalCorrelatedFrameRequiresNegotiation(t *testing.T) {
	frame := readVectorFrame(t, "frame_correlated_not_negotiated.bin")
	_, _, _, err := decodeFramePayload(frame, EncodingJSON, 0)
	var protocolError *Error
	if !errors.As(err, &protocolError) || protocolError.Code != ErrProtocolViolation {
		t.Fatalf("expected ERR_PROTOCOL_VIOLATION, got %v", err)
	}
}

func TestCC010CanonicalFragmentPrefixOrderAndReassembly(t *testing.T) {
	client := &Client{
		fragments:        make(map[uint32]*fragmentState),
		fragmentChannels: make(map[Channel]uint32),
	}

	first := readVectorFrame(t, "frame_fragment_correlated_first.bin")
	firstMessage, fragmentID, firstData, err := decodeFramePayload(first, EncodingJSON, CapabilityCorrelation)
	if err != nil {
		t.Fatalf("decode first fragment: %v", err)
	}
	if fragmentID != 7 || firstMessage.correlationID != 42 {
		t.Fatalf("first prefix order mismatch: fragment=%d correlation=%d", fragmentID, firstMessage.correlationID)
	}
	if _, complete, err := client.consumeFragment(fragmentID, firstMessage, firstData, false); err != nil || complete {
		t.Fatalf("first fragment result: complete=%t err=%v", complete, err)
	}

	last := readVectorFrame(t, "frame_fragment_correlated_last.bin")
	lastMessage, lastFragmentID, lastData, err := decodeFramePayload(last, EncodingJSON, CapabilityCorrelation)
	if err != nil {
		t.Fatalf("decode last fragment: %v", err)
	}
	assembled, complete, err := client.consumeFragment(lastFragmentID, lastMessage, lastData, true)
	if err != nil || !complete || string(assembled) != `"Hello World"` {
		t.Fatalf("reassembly mismatch: data=%q complete=%t err=%v", assembled, complete, err)
	}
}

func TestCC010CanonicalOversizedFrameRejectedBeforeBodyRead(t *testing.T) {
	clientConn, engineConn := net.Pipe()
	defer clientConn.Close()
	defer engineConn.Close()
	vector := readSpecVector(t, "frame_oversized.bin")
	go func() { _, _ = engineConn.Write(vector) }()

	_, err := readRawFrame(clientConn)
	var protocolError *Error
	if !errors.As(err, &protocolError) || protocolError.Code != ErrPayloadTooLarge {
		t.Fatalf("expected ERR_PAYLOAD_TOO_LARGE, got %v", err)
	}
}

func TestCC010CanonicalControlPingProducesPong(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{Heartbeat: HeartbeatOptions{Disabled: true}})
	defer client.Close()
	engineConn := connectTestEngine(t, client, EncodingMsgPack, 0, "vector-ping")
	defer engineConn.Close()
	waitConnected(t, client)

	ping := readSpecVector(t, "control_ping.bin")
	go func() { _, _ = engineConn.Write(ping) }()
	pong, err := readFrameWithTimeout(engineConn)
	if err != nil {
		t.Fatalf("read pong: %v", err)
	}
	if pong.channel != ChannelControl || pong.flags != 0 {
		t.Fatalf("pong framing mismatch: %+v", pong)
	}
	var payload map[string]any
	if err := json.Unmarshal(pong.payload, &payload); err != nil {
		t.Fatalf("decode pong: %v", err)
	}
	if payload["type"] != "pong" || payload["seq"] != float64(1) {
		t.Fatalf("pong payload mismatch: %v", payload)
	}
}

func TestCC018CanonicalControlErrorIsTerminalAndTyped(t *testing.T) {
	client := openConfiguredTestClient(t, ListenOptions{Heartbeat: HeartbeatOptions{Disabled: true}})
	defer client.Close()
	engineConn := connectTestEngine(t, client, EncodingJSON, 0, "vector-error")
	defer engineConn.Close()
	waitConnected(t, client)

	errorsCh := make(chan error, 2)
	client.OnError(func(err error) { errorsCh <- err })
	controlError := readSpecVector(t, "control_error.bin")
	go func() { _, _ = engineConn.Write(controlError) }()

	select {
	case err := <-errorsCh:
		var protocolError *Error
		if !errors.As(err, &protocolError) || protocolError.Code != ErrPayloadTooLarge {
			t.Fatalf("expected typed 413 Control error, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Control error was not surfaced")
	}
	deadline := time.Now().Add(time.Second)
	for {
		if _, ok := client.Session(); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("terminal Control error did not end the session")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCC010AndCC017CanonicalOpaqueCommandRemainsFireAndForget(t *testing.T) {
	markCanonicalCases(t, "CC-017")
	client := openConfiguredTestClient(t, ListenOptions{Heartbeat: HeartbeatOptions{Disabled: true}})
	defer client.Close()
	engineConn := connectTestEngine(t, client, EncodingJSON, CapabilityCorrelation, "vector-command")
	defer engineConn.Close()
	waitConnected(t, client)

	sendDone := make(chan error, 1)
	go func() {
		sendDone <- client.Send(map[string]any{"action": "test"}, ChannelCommand)
	}()
	frame, err := readFrameWithTimeout(engineConn)
	if err != nil {
		t.Fatalf("read command: %v", err)
	}
	if err := <-sendDone; err != nil {
		t.Fatalf("Send: %v", err)
	}
	if frame.channel != ChannelCommand || frame.flags != 0 {
		t.Fatalf("fire-and-forget framing changed: %+v", frame)
	}
	var payload map[string]any
	if err := json.Unmarshal(frame.payload, &payload); err != nil || payload["action"] != "test" {
		t.Fatalf("fire-and-forget payload mismatch: payload=%v err=%v", payload, err)
	}

	canonical := readVectorFrame(t, "frame_channel_command.bin")
	var canonicalPayload map[string]any
	if err := json.Unmarshal(canonical.payload, &canonicalPayload); err != nil || canonicalPayload["action"] != payload["action"] {
		t.Fatalf("canonical command semantics differ: payload=%v err=%v", canonicalPayload, err)
	}
}

func readVectorFrame(t *testing.T, name string) rawFrame {
	t.Helper()
	clientConn, engineConn := net.Pipe()
	defer clientConn.Close()
	defer engineConn.Close()
	vector := readSpecVector(t, name)
	go func() { _, _ = engineConn.Write(vector) }()
	frame, err := readRawFrame(clientConn)
	if err != nil {
		t.Fatalf("read vector frame %q: %v", name, err)
	}
	return frame
}

func readSpecVector(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(specVectorRoot(t), name))
	if err != nil {
		t.Fatalf("read vector %q: %v", name, err)
	}
	return data
}

func specVectorRoot(t *testing.T) string {
	t.Helper()
	candidates := []string{
		filepath.Join("yuumi-spec", "test-vectors"),
		filepath.Join("..", "yuumi-spec", "test-vectors"),
		filepath.Join("..", "..", "yuumi-spec", "test-vectors"),
	}
	for _, candidate := range candidates {
		if info, err := os.Stat(candidate); err == nil && info.IsDir() {
			return candidate
		}
	}
	t.Fatal("yuumi-spec/test-vectors not found")
	return ""
}

/*
 * vectors_test.go: Direct consumption of every canonical task 02 vector plus client-side behaviour checks.
 * - Verifies every binary fixture against its annotated hexadecimal representation.
 * - Proves handshake bytes, correlation negotiation, prefix order, size rejection, and Control ping handling.
 * - Keeps the test source anchored to yuumi-spec rather than copying fixtures into the SDK.
 */

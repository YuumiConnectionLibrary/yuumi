package yuumi

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"testing"
	"time"
)

const testkitTimeout = 2 * time.Second

func markCanonicalCases(t *testing.T, identifiers ...string) {
	t.Helper()
	for _, identifier := range identifiers {
		t.Log(identifier)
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
	ctx, cancel := context.WithTimeout(context.Background(), testkitTimeout)
	defer cancel()
	conn, err := dialTestTransport(ctx, client.address)
	if err != nil {
		t.Fatalf("dial Go listener: %v", err)
	}
	return conn
}

func connectTestEngine(t *testing.T, client *Client, encoding Encoding, capabilities Capabilities, sessionID string) net.Conn {
	t.Helper()
	conn := dialTestEngine(t, client)
	if _, err := engineHandshake(conn, encoding, capabilities, sessionID); err != nil {
		_ = conn.Close()
		t.Fatalf("complete engine dialer handshake: %v", err)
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
	if err := conn.SetReadDeadline(time.Now().Add(testkitTimeout)); err != nil {
		return nil, err
	}
	handshake := make([]byte, 16)
	_, err := io.ReadFull(conn, handshake)
	_ = conn.SetReadDeadline(time.Time{})
	return handshake, err
}

func waitConnected(t *testing.T, client *Client) SessionView {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkitTimeout)
	defer cancel()
	view, err := client.WaitConnected(ctx)
	if err != nil {
		t.Fatalf("wait for Go listener session: %v", err)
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
	if err := conn.SetReadDeadline(time.Now().Add(testkitTimeout)); err != nil {
		return rawFrame{}, err
	}
	frame, err := readRawFrame(conn)
	_ = conn.SetReadDeadline(time.Time{})
	return frame, err
}

/*
 * This private client testkit simulates only the engine dialer counterpart.
 * It is compiled exclusively with Go tests and never enters the runtime package.
 */

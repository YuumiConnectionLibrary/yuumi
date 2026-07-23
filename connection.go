package yuumi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"time"
)

type sessionConnection struct {
	conn         net.Conn
	encoding     Encoding
	capabilities Capabilities
	sessionID    string
}

func establishSession(address string) (*sessionConnection, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialTransport(ctx, address)
	if err != nil {
		return nil, &Error{Code: ErrPipeFailed, Message: fmt.Sprintf("dial local endpoint: %v", err), Cause: err}
	}

	session, err := performClientHandshake(conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return session, nil
}

func performClientHandshake(conn net.Conn) (*sessionConnection, error) {
	packet := buildHandshakePacket(os.Getpid(), clientCapabilities)
	if err := conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return nil, &Error{Code: ErrWriteFailed, Message: "set handshake write deadline", Cause: err}
	}
	if err := writeAll(conn, packet); err != nil {
		return nil, &Error{Code: ErrWriteFailed, Message: "write handshake", Cause: err}
	}

	ack := make([]byte, 4)
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return nil, &Error{Code: ErrReadTimeout, Message: "set handshake read deadline", Cause: err}
	}
	if _, err := io.ReadFull(conn, ack); err != nil {
		return nil, &Error{Code: ErrConnectionLost, Message: "read handshake ACK", Cause: err}
	}

	selected, capabilities, err := validateACK(ack, encodingCaps, clientCapabilities)
	if err != nil {
		return nil, err
	}

	frame, err := readRawFrame(conn)
	if err != nil {
		return nil, err
	}
	if frame.channel != ChannelControl || frame.flags != 0 {
		return nil, NewError(ErrProtocolViolation, "first post-ACK frame must be an unflagged Control session message")
	}

	var control struct {
		Type      string `json:"type"`
		SessionID string `json:"session_id"`
	}
	if err := json.Unmarshal(frame.payload, &control); err != nil {
		return nil, &Error{Code: ErrProtocolViolation, Message: "decode session assignment", Cause: err}
	}
	if control.Type != "session" || !validSessionID(control.SessionID) {
		return nil, NewError(ErrProtocolViolation, "invalid session assignment")
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return nil, &Error{Code: ErrInternal, Message: "clear handshake deadlines", Cause: err}
	}

	return &sessionConnection{
		conn:         conn,
		encoding:     selected,
		capabilities: capabilities,
		sessionID:    control.SessionID,
	}, nil
}

func validateACK(ack []byte, advertisedEncodings Encoding, advertisedCapabilities Capabilities) (Encoding, Capabilities, error) {
	if len(ack) != 4 {
		return 0, 0, NewError(ErrProtocolViolation, "ACK must contain exactly four bytes")
	}
	selected := Encoding(ack[0])
	if selected != EncodingJSON && selected != EncodingMsgPack {
		return 0, 0, NewError(ErrProtocolViolation, fmt.Sprintf("ACK selected invalid encoding 0x%02x", ack[0]))
	}
	if selected&advertisedEncodings == 0 {
		return 0, 0, NewError(ErrProtocolViolation, fmt.Sprintf("ACK selected unadvertised encoding 0x%02x", ack[0]))
	}
	capabilities := readCapabilities(ack[1:4])
	if capabilities&^advertisedCapabilities != 0 {
		return 0, 0, NewError(ErrProtocolViolation, "ACK returned an unadvertised capability")
	}
	return selected, capabilities, nil
}

/*
 * connection.go: Dial, client handshake, ACK validation, and mandatory session assignment.
 * - Closes every failed connection and leaves no dispatcher behind on partial establishment.
 * - Rejects unadvertised encodings and capabilities before accepting application traffic.
 * - Treats the first post-ACK Control session frame as part of connection establishment.
 */

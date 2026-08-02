package yuumi

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
)

type sessionNegotiation struct {
	encoding     Encoding
	capabilities Capabilities
	sessionID    string
}

func performClientHandshake(conn net.Conn, advertisedEncodings Encoding, advertisedCapabilities Capabilities) (sessionNegotiation, error) {
	if err := writeAll(conn, buildHandshakeOffer(os.Getpid(), advertisedEncodings, advertisedCapabilities)); err != nil {
		return sessionNegotiation{}, &ClientError{Kind: ErrorHandshake, Phase: "handshake_write", Message: "write client handshake", Cause: err}
	}

	ack := make([]byte, 4)
	if _, err := io.ReadFull(conn, ack); err != nil {
		return sessionNegotiation{}, &ClientError{Kind: ErrorHandshake, Phase: "ack_read", Message: "read exact ACK", Cause: err}
	}
	encoding, capabilities, err := validateACK(ack, advertisedEncodings, advertisedCapabilities)
	if err != nil {
		return sessionNegotiation{}, err
	}

	frame, err := readRawFrame(conn)
	if err != nil {
		return sessionNegotiation{}, &ClientError{Kind: ErrorHandshake, Phase: "session_assignment", Message: "read session assignment", Cause: err}
	}
	if frame.channel != ChannelControl || frame.flags != 0 {
		return sessionNegotiation{}, &ClientError{Kind: ErrorHandshake, Phase: "session_assignment", Message: "first post-ACK frame must be unflagged Control"}
	}
	var assignment struct {
		Type      string `json:"type"`
		SessionID string `json:"session_id"`
	}
	if err := json.Unmarshal(frame.payload, &assignment); err != nil {
		return sessionNegotiation{}, &ClientError{Kind: ErrorHandshake, Phase: "session_assignment", Message: "decode session assignment", Cause: err}
	}
	if assignment.Type != "session" || !validSessionID(assignment.SessionID) {
		return sessionNegotiation{}, &ClientError{Kind: ErrorHandshake, Phase: "session_assignment", Message: "invalid session assignment", Cause: NewError(ErrProtocolViolation, "invalid session assignment")}
	}
	return sessionNegotiation{encoding: encoding, capabilities: capabilities, sessionID: assignment.SessionID}, nil
}

func validateACK(ack []byte, advertisedEncodings Encoding, advertisedCapabilities Capabilities) (Encoding, Capabilities, error) {
	if len(ack) != 4 {
		return 0, 0, NewError(ErrProtocolViolation, "ACK must contain exactly 4 bytes")
	}
	selected := Encoding(ack[0])
	if selected != EncodingJSON && selected != EncodingMsgPack {
		return 0, 0, &ClientError{Kind: ErrorEncoding, Phase: "ack_validate", Message: fmt.Sprintf("ACK selected invalid encoding 0x%02x", ack[0]), Cause: NewError(ErrProtocolViolation, "ACK selected an invalid encoding")}
	}
	if selected&advertisedEncodings == 0 {
		return 0, 0, &ClientError{Kind: ErrorEncoding, Phase: "ack_validate", Message: fmt.Sprintf("ACK selected unadvertised encoding 0x%02x", ack[0]), Cause: NewError(ErrProtocolViolation, "ACK selected an unadvertised encoding")}
	}
	capabilities := readCapabilities(ack[1:4])
	if capabilities&^advertisedCapabilities != 0 {
		return 0, 0, &ClientError{Kind: ErrorCapability, Phase: "ack_validate", Message: "ACK returned an unadvertised capability", Cause: NewError(ErrProtocolViolation, "ACK returned an unadvertised capability")}
	}
	return selected, capabilities, nil
}

/*
 * connection.go: Listener-side client handshake, ACK validation, and mandatory assignment.
 * - Sends the client offer only after the transport candidate has passed peer checks.
 * - Keeps the candidate outside connected state until all three establishment phases succeed.
 * - Returns phase-specific handshake errors so a rejected candidate cannot masquerade as a disconnect.
 */

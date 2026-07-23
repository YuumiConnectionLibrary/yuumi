package yuumi

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"
)

type rawFrame struct {
	channel Channel
	flags   byte
	payload []byte
}

type wireMessage struct {
	data          any
	channel       Channel
	correlated    bool
	correlationID uint32
}

type fragmentState struct {
	channel       Channel
	correlated    bool
	correlationID uint32
	updatedAt     time.Time
	data          []byte
}

func readRawFrame(conn net.Conn) (rawFrame, error) {
	header := make([]byte, 6)
	if _, err := io.ReadFull(conn, header); err != nil {
		return rawFrame{}, err
	}

	length := binary.BigEndian.Uint32(header[0:4])
	if length > maxMessageSize {
		return rawFrame{}, NewError(ErrPayloadTooLarge, "frame payload exceeds 16 MiB")
	}

	channel := Channel(header[4])
	if channel > ChannelData {
		return rawFrame{}, NewError(ErrProtocolViolation, "unknown frame channel")
	}
	flags := header[5]
	if flags&^frameFlagsMask != 0 {
		return rawFrame{}, NewError(ErrProtocolViolation, "frame contains reserved flags")
	}
	if flags&flagLastFragment != 0 && flags&flagFragment == 0 {
		return rawFrame{}, NewError(ErrProtocolViolation, "FLAG_LAST_FRAG requires FLAG_FRAGMENT")
	}

	payload := make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return rawFrame{}, err
	}
	return rawFrame{channel: channel, flags: flags, payload: payload}, nil
}

func writeRawFrame(conn net.Conn, payload []byte, channel Channel, flags byte) error {
	if len(payload) > int(maxMessageSize) {
		return NewError(ErrPayloadTooLarge, "frame payload exceeds 16 MiB")
	}
	header := make([]byte, 6)
	binary.BigEndian.PutUint32(header[0:4], uint32(len(payload)))
	header[4] = byte(channel)
	header[5] = flags
	if err := writeAll(conn, header); err != nil {
		return err
	}
	return writeAll(conn, payload)
}

func writeAll(conn net.Conn, data []byte) error {
	for len(data) > 0 {
		written, err := conn.Write(data)
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		data = data[written:]
	}
	return nil
}

func decodeFramePayload(frame rawFrame, encoding Encoding, capabilities Capabilities) (wireMessage, uint32, []byte, error) {
	if frame.channel == ChannelCommand {
		return wireMessage{}, 0, nil, NewError(ErrProtocolViolation, "engine sent a client-only Command frame")
	}
	if frame.channel == ChannelControl && frame.flags != 0 {
		return wireMessage{}, 0, nil, NewError(ErrProtocolViolation, "Control frames must be unflagged")
	}
	if frame.flags&flagCorrelated != 0 && capabilities&CapabilityCorrelation == 0 {
		return wireMessage{}, 0, nil, NewError(ErrProtocolViolation, "correlated frame received without negotiated capability")
	}

	payload := frame.payload
	var fragmentID uint32
	if frame.flags&flagFragment != 0 {
		if len(payload) < 4 {
			return wireMessage{}, 0, nil, NewError(ErrProtocolViolation, "fragment frame is missing fragment_id")
		}
		fragmentID = binary.BigEndian.Uint32(payload[0:4])
		payload = payload[4:]
	}

	message := wireMessage{channel: frame.channel}
	if frame.flags&flagCorrelated != 0 {
		if len(payload) < 4 {
			return wireMessage{}, 0, nil, NewError(ErrProtocolViolation, "correlated frame is missing correlation_id")
		}
		message.correlated = true
		message.correlationID = binary.BigEndian.Uint32(payload[0:4])
		payload = payload[4:]
	}
	return message, fragmentID, payload, nil
}

func encodeFramePayload(data any, channel Channel, encoding Encoding, correlationID *uint32) ([]byte, byte, error) {
	if channel != ChannelCommand && channel != ChannelData {
		return nil, 0, NewError(ErrProtocolViolation, "client application sends are allowed only on Command and Data channels")
	}
	body, err := encodePayload(data, encoding)
	if err != nil {
		return nil, 0, &Error{Code: ErrInternal, Message: fmt.Sprintf("encode payload: %v", err), Cause: err}
	}
	flags := byte(0)
	if correlationID != nil {
		if len(body) > int(maxMessageSize)-4 {
			return nil, 0, NewError(ErrPayloadTooLarge, "correlated payload exceeds 16 MiB including its prefix")
		}
		prefixed := make([]byte, 4+len(body))
		binary.BigEndian.PutUint32(prefixed[0:4], *correlationID)
		copy(prefixed[4:], body)
		body = prefixed
		flags = flagCorrelated
	}
	if len(body) > int(maxMessageSize) {
		return nil, 0, NewError(ErrPayloadTooLarge, "message payload exceeds 16 MiB")
	}
	return body, flags, nil
}

/*
 * frame.go: Defensive frame I/O and prefix processing.
 * - Validates declared sizes, channels, flags, and correlation negotiation before allocation or dispatch.
 * - Preserves the required fragment_id then correlation_id prefix order.
 * - Uses complete writes so fire-and-forget and correlated frames cannot be truncated by partial I/O.
 */

package yuumi

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"

	"github.com/vmihailenco/msgpack/v5"
)

const (
	protocolMagic      uint32 = 0x59554D49
	maxMessageSize     uint32 = 16 * 1024 * 1024
	encodingCaps              = EncodingJSON | EncodingMsgPack
	clientCapabilities        = CapabilityCorrelation
	flagFragment       byte   = 0x01
	flagLastFragment   byte   = 0x02
	flagCorrelated     byte   = 0x04
	frameFlagsMask     byte   = flagFragment | flagLastFragment | flagCorrelated
)

const MaxMessageSize = maxMessageSize

func buildHandshakePacket(pid int, capabilities Capabilities) []byte {
	return buildHandshakeOffer(pid, encodingCaps, capabilities)
}

func buildHandshakeOffer(pid int, encodings Encoding, capabilities Capabilities) []byte {
	packet := make([]byte, 16)
	binary.BigEndian.PutUint32(packet[0:4], protocolMagic)
	binary.BigEndian.PutUint32(packet[4:8], ProtocolVersion)
	binary.BigEndian.PutUint32(packet[8:12], uint32(pid))
	packet[12] = byte(encodings)
	putCapabilities(packet[13:16], capabilities)
	return packet
}

func putCapabilities(target []byte, capabilities Capabilities) {
	target[0] = byte(capabilities >> 16)
	target[1] = byte(capabilities >> 8)
	target[2] = byte(capabilities)
}

func readCapabilities(source []byte) Capabilities {
	return Capabilities(source[0])<<16 | Capabilities(source[1])<<8 | Capabilities(source[2])
}

func encodePayload(data any, encoding Encoding) ([]byte, error) {
	if encoding == EncodingMsgPack {
		return msgpack.Marshal(data)
	}
	return json.Marshal(data)
}

func decodePayload(body []byte, encoding Encoding) (any, error) {
	var output any
	if encoding == EncodingMsgPack {
		if err := msgpack.Unmarshal(body, &output); err != nil {
			return nil, err
		}
		return output, nil
	}
	if err := json.Unmarshal(body, &output); err != nil {
		return nil, err
	}
	return output, nil
}

func Decode(data any, value any) error {
	if value == nil {
		return &ConfigurationError{Field: "Decode value", Message: "must not be nil"}
	}
	body, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("encode intermediate value: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	if err := decoder.Decode(value); err != nil {
		return fmt.Errorf("decode typed value: %w", err)
	}
	return nil
}

func validSessionID(sessionID string) bool {
	if len(sessionID) == 0 || len(sessionID) > 128 {
		return false
	}
	for index := 0; index < len(sessionID); index++ {
		if sessionID[index] < 0x20 || sessionID[index] > 0x7e {
			return false
		}
	}
	return true
}

/*
 * protocol.go: Wire constants, handshake fields, payload codecs, and typed decoding.
 * - Advertises JSON, MessagePack, and CAP_CORRELATION in the version 1 handshake.
 * - Handles the 24-bit capability mask and all baseline frame flags in Big-Endian order.
 * - Represents decoded objects, arrays, and scalars as any and converts them through Decode.
 */

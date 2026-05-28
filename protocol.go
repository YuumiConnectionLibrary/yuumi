package yuumi

import (
	"encoding/binary"
	"encoding/json"

	"github.com/vmihailenco/msgpack/v5"
)

const protocolMagic uint32 = 0x59554D49
const maxMessageSize uint32 = 16 * 1024 * 1024

const MaxMessageSize = maxMessageSize

const encodingCaps Encoding = EncodingJSON | EncodingMsgPack

func buildHandshakePacket(pid int) []byte {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint32(buf[0:4], protocolMagic)
	binary.BigEndian.PutUint32(buf[4:8], ProtocolVersion)
	binary.BigEndian.PutUint32(buf[8:12], uint32(pid))
	buf[12] = byte(encodingCaps)
	return buf
}

func encodePayload(data interface{}, enc Encoding) ([]byte, error) {
	if enc == EncodingMsgPack {
		return msgpack.Marshal(data)
	}
	return json.Marshal(data)
}

func decodePayload(body []byte, enc Encoding) (map[string]interface{}, error) {
	var out map[string]interface{}
	if enc == EncodingMsgPack {
		err := msgpack.Unmarshal(body, &out)
		return out, err
	}
	err := json.Unmarshal(body, &out)
	return out, err
}

/*
 * protocol.go: Frame and handshake serialization helpers.
 * - Defines the protocol magic and payload size guard used by the Go client.
 * - Builds the 16-byte handshake packet with version, PID, and encoding capabilities.
 * - Encodes and decodes frame payloads using negotiated JSON or MsgPack serialization.
 */

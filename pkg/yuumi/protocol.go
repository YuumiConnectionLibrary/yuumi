package yuumi

import (
	"encoding/binary"
	"encoding/json"

	"github.com/vmihailenco/msgpack/v5"
)

const protocolMagic uint32 = 0x59554D49
const maxMessageSize uint32 = 16 * 1024 * 1024

// MaxMessageSize is the maximum payload size the decoder will accept before rejecting a frame.
const MaxMessageSize = maxMessageSize

// encodingCaps is the bitmask of encodings this client supports, sent in the handshake.
// Both JSON and MsgPack are supported; the server picks one.
const encodingCaps Encoding = EncodingJSON | EncodingMsgPack

// buildHandshakePacket constructs the 16-byte handshake payload sent to the server.
//
// Layout (BigEndian):
//
//	[4B magic][4B version][4B PID][1B encoding_caps][3B reserved]
func buildHandshakePacket(pid int) []byte {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint32(buf[0:4], protocolMagic)
	binary.BigEndian.PutUint32(buf[4:8], ProtocolVersion)
	binary.BigEndian.PutUint32(buf[8:12], uint32(pid))
	buf[12] = byte(encodingCaps)
	return buf
}

// encodePayload serializes data using the negotiated encoding.
func encodePayload(data interface{}, enc Encoding) ([]byte, error) {
	if enc == EncodingMsgPack {
		return msgpack.Marshal(data)
	}
	return json.Marshal(data)
}

// decodePayload deserializes a raw frame body using the negotiated encoding.
func decodePayload(body []byte, enc Encoding) (map[string]interface{}, error) {
	var out map[string]interface{}
	if enc == EncodingMsgPack {
		err := msgpack.Unmarshal(body, &out)
		return out, err
	}
	err := json.Unmarshal(body, &out)
	return out, err
}

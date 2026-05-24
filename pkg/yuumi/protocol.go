package yuumi

import (
	"encoding/binary"
)

const protocolMagic uint32 = 0x59554D49
const maxMessageSize uint32 = 16 * 1024 * 1024

func buildHandshakePacket(pid int) []byte {
	buf := make([]byte, 12)
	binary.BigEndian.PutUint32(buf[0:4], protocolMagic)
	binary.BigEndian.PutUint32(buf[4:8], ProtocolVersion)
	binary.BigEndian.PutUint32(buf[8:12], uint32(pid))
	return buf
}

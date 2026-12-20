package tunnel

import (
	"encoding/binary"
	"io"

	"github.com/v2fly/v2ray-core/v5/common/buf"
)

const (
	handshakeMagic   = "PRLY"
	handshakeVersion = byte(1)
	channelReverse   = byte('R')
	channelForward   = byte('F')
	maxTokenSize     = 4096
)

func writeHandshake(w buf.Writer, channel byte, token string) error {
	if len(token) == 0 || len(token) > maxTokenSize {
		return newError("invalid pair token length")
	}
	header := make([]byte, 8+len(token))
	copy(header[0:4], handshakeMagic)
	header[4] = handshakeVersion
	header[5] = channel
	binary.BigEndian.PutUint16(header[6:8], uint16(len(token)))
	copy(header[8:], token)
	return w.WriteMultiBuffer(buf.MergeBytes(nil, header))
}

func readHandshake(reader *buf.BufferedReader) (byte, string, error) {
	header := make([]byte, 8)
	if _, err := io.ReadFull(reader, header); err != nil {
		return 0, "", newError("failed to read tunnel handshake").Base(err)
	}
	if string(header[0:4]) != handshakeMagic {
		return 0, "", newError("invalid tunnel handshake magic")
	}
	if header[4] != handshakeVersion {
		return 0, "", newError("unsupported tunnel handshake version")
	}
	channel := header[5]
	if channel != channelReverse && channel != channelForward {
		return 0, "", newError("invalid tunnel channel")
	}
	tokenSize := int(binary.BigEndian.Uint16(header[6:8]))
	if tokenSize == 0 || tokenSize > maxTokenSize {
		return 0, "", newError("invalid tunnel token size")
	}
	tokenBytes := make([]byte, tokenSize)
	if _, err := io.ReadFull(reader, tokenBytes); err != nil {
		return 0, "", newError("failed to read tunnel token").Base(err)
	}
	return channel, string(tokenBytes), nil
}

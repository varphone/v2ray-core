package tunnel

import (
	"encoding/binary"
	"io"

	"github.com/v2fly/v2ray-core/v5/common/buf"
)

const maxUDPFrameSize = 65535

func writeUDPFrame(w buf.Writer, payload []byte) error {
	if len(payload) > maxUDPFrameSize {
		return newError("tunnel UDP datagram too large")
	}
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	copy(frame[4:], payload)
	return w.WriteMultiBuffer(buf.MergeBytes(nil, frame))
}

func readUDPFrame(r *buf.BufferedReader) ([]byte, error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	size := int(binary.BigEndian.Uint32(header))
	if size < 0 || size > maxUDPFrameSize {
		return nil, newError("invalid tunnel UDP frame size")
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

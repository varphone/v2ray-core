package tunnel

import (
	"net"
	"sync"
	"time"

	"github.com/v2fly/v2ray-core/v5/common"
	"github.com/v2fly/v2ray-core/v5/common/buf"
	"github.com/v2fly/v2ray-core/v5/transport"
	"github.com/v2fly/v2ray-core/v5/transport/pipe"
)

const streamPipeSize = 64 * 1024

func closeLink(link *transport.Link) {
	if link == nil {
		return
	}
	common.Interrupt(link.Reader)
	common.Close(link.Writer)
}

func linkFromConn(conn net.Conn) *transport.Link {
	upR, upW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	downR, downW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	var once sync.Once
	closeConn := func() {
		once.Do(func() {
			_ = conn.Close()
		})
	}

	go func() {
		_ = buf.Copy(buf.NewReader(conn), downW)
		common.Close(downW)
		common.Interrupt(upR)
		closeConn()
	}()
	go func() {
		_ = buf.Copy(upR, buf.NewWriter(conn))
		common.Interrupt(downR)
		closeConn()
	}()

	return &transport.Link{Reader: downR, Writer: upW}
}

func dialTCP(target string) (*transport.Link, error) {
	conn, err := net.DialTimeout("tcp", target, 10*time.Second)
	if err != nil {
		return nil, newError("failed to dial local target " + target).Base(err)
	}
	return linkFromConn(conn), nil
}

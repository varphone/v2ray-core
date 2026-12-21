package tunnel

import (
	"context"
	stdnet "net"
	"sync"
	"time"

	"github.com/v2fly/v2ray-core/v5/common"
	"github.com/v2fly/v2ray-core/v5/common/buf"
	v2net "github.com/v2fly/v2ray-core/v5/common/net"
	"github.com/v2fly/v2ray-core/v5/common/session"
	"github.com/v2fly/v2ray-core/v5/transport"
	"github.com/v2fly/v2ray-core/v5/transport/pipe"
)

const udpSessionIdle = 60 * time.Second
const maxUDPSessionsPerForward = 256

type udpForwardSession struct {
	client    *tunnelClient
	conn      *stdnet.UDPConn
	source    *stdnet.UDPAddr
	entry     forwardEntry
	ingress   chan []byte
	done      chan struct{}
	once      sync.Once
	start     time.Time
	firstByte sync.Once
}

func (s *udpForwardSession) close() {
	s.once.Do(func() {
		close(s.done)
	})
}

func (c *tunnelClient) udpAcceptLoop(conn *stdnet.UDPConn, entry forwardEntry) {
	defer c.wg.Done()
	sessions := make(map[string]*udpForwardSession)
	var mu sync.Mutex
	buf := make([]byte, maxUDPFrameSize)
	for {
		n, addr, err := conn.ReadFromUDP(buf)
		if err != nil {
			if c.ctx.Err() != nil {
				return
			}
			newError("tunnel UDP read failed").Base(err).AtWarning().WriteToLog()
			continue
		}
		if n <= 0 {
			continue
		}
		data := append([]byte(nil), buf[:n]...)
		key := addr.String()
		mu.Lock()
		session := sessions[key]
		if session == nil {
			if len(sessions) >= maxUDPSessionsPerForward {
				mu.Unlock()
				continue
			}
			session = &udpForwardSession{
				client:  c,
				conn:    conn,
				source:  addr,
				entry:   entry,
				ingress: make(chan []byte, 32),
				done:    make(chan struct{}),
			}
			sessions[key] = session
			go func(key string, session *udpForwardSession) {
				session.run()
				mu.Lock()
				delete(sessions, key)
				mu.Unlock()
			}(key, session)
		}
		mu.Unlock()
		select {
		case session.ingress <- data:
		default:
			// Drop on congestion rather than blocking the UDP reader.
		}
	}
}

func (s *udpForwardSession) run() {
	defer s.close()
	worker := s.client.getForwardWorker()
	if worker == nil || worker.Closed() {
		return
	}
	toRemoteR, toRemoteW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	fromRemoteR, fromRemoteW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	target := s.entry.service
	if s.entry.peer != "" {
		target = s.entry.peer + "." + s.entry.service
	}
	ctx := session.ContextWithOutbound(s.client.ctx, &session.Outbound{
		Target: v2net.TCPDestination(v2net.DomainAddress(target), 0),
	})
	if !worker.Dispatch(ctx, &transport.Link{Reader: toRemoteR, Writer: fromRemoteW}) {
		common.Close(toRemoteW)
		common.Interrupt(toRemoteR)
		common.Close(fromRemoteW)
		common.Interrupt(fromRemoteR)
		return
	}
	s.client.beginStream()
	s.start = time.Now()
	defer s.client.endStream()
	defer common.Close(toRemoteW)
	defer common.Interrupt(fromRemoteR)

	go func() {
		defer s.close()
		reader := &buf.BufferedReader{Reader: fromRemoteR}
		for {
			payload, err := readUDPFrame(reader)
			if err != nil {
				return
			}
			s.firstByte.Do(func() { s.client.recordFirstByte(time.Since(s.start)) })
			s.client.addTraffic(0, uint64(len(payload)))
			_, _ = s.conn.WriteToUDP(payload, s.source)
		}
	}()

	idle := time.NewTimer(udpSessionIdle)
	defer idle.Stop()
	for {
		select {
		case <-s.client.ctx.Done():
			return
		case <-s.done:
			return
		case <-idle.C:
			return
		case data := <-s.ingress:
			if err := writeUDPFrame(toRemoteW, data); err != nil {
				return
			}
			s.client.addTraffic(uint64(len(data)), 0)
			if !idle.Stop() {
				select {
				case <-idle.C:
				default:
				}
			}
			idle.Reset(udpSessionIdle)
		}
	}
}

func dispatchUDPExpose(ctx context.Context, entry exposeEntry) (*transport.Link, error) {
	conn, err := (&stdnet.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, "udp", entry.target)
	if err != nil {
		return nil, newError("failed to dial tunnel UDP target " + entry.target).Base(err)
	}
	inR, inW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	outR, outW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	var once sync.Once
	closeConn := func() {
		once.Do(func() {
			_ = conn.Close()
		})
	}

	go func() {
		defer closeConn()
		reader := &buf.BufferedReader{Reader: inR}
		for {
			payload, err := readUDPFrame(reader)
			if err != nil {
				return
			}
			if _, err := conn.Write(payload); err != nil {
				return
			}
		}
	}()
	go func() {
		defer closeConn()
		defer common.Close(outW)
		buf := make([]byte, maxUDPFrameSize)
		for {
			n, err := conn.Read(buf)
			if err != nil {
				return
			}
			if err := writeUDPFrame(outW, buf[:n]); err != nil {
				return
			}
		}
	}()
	return &transport.Link{Reader: outR, Writer: inW}, nil
}

package websocket

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/v2fly/v2ray-core/v5/common/buf"
	"github.com/v2fly/v2ray-core/v5/common/errors"
	"github.com/v2fly/v2ray-core/v5/common/serial"
)

var _ buf.Writer = (*connection)(nil)

var (
	// websocketPingInterval is the interval between WebSocket ping frames.
	// Pings keep idle connections alive through CDN/reverse-proxy timeouts.
	websocketPingInterval = 30 * time.Second
	websocketPingTimeout  = 10 * time.Second
	// Connections with recent traffic skip the heartbeat; an idle connection
	// is pinged within one interval after it crosses this threshold.
	websocketPingIdle = 20 * time.Second
)

// connection is a wrapper for net.Conn over WebSocket connection.
type connection struct {
	conn       *websocket.Conn
	reader     io.Reader
	remoteAddr net.Addr

	shouldWait        bool
	delayedDialFinish context.Context
	finishedDial      context.CancelFunc
	dialer            DelayedDialer

	heartbeatOnce     sync.Once
	closeOnce         sync.Once
	closed            chan struct{}
	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration
	heartbeatIdle     time.Duration
	lastActivity      atomic.Int64
}

type DelayedDialer interface {
	Dial(earlyData []byte) (*websocket.Conn, error)
}

func newConnection(conn *websocket.Conn, remoteAddr net.Addr) *connection {
	c := &connection{
		conn:              conn,
		remoteAddr:        remoteAddr,
		closed:            make(chan struct{}),
		heartbeatInterval: websocketPingInterval,
		heartbeatTimeout:  websocketPingTimeout,
		heartbeatIdle:     websocketPingIdle,
	}
	c.markActivity()
	c.startHeartbeat()
	return c
}

func newConnectionWithEarlyData(conn *websocket.Conn, remoteAddr net.Addr, earlyData io.Reader) *connection {
	c := &connection{
		conn:              conn,
		remoteAddr:        remoteAddr,
		reader:            earlyData,
		closed:            make(chan struct{}),
		heartbeatInterval: websocketPingInterval,
		heartbeatTimeout:  websocketPingTimeout,
		heartbeatIdle:     websocketPingIdle,
	}
	c.markActivity()
	c.startHeartbeat()
	return c
}

func newConnectionWithDelayedDial(dialer DelayedDialer) *connection {
	delayedDialContext, cancelFunc := context.WithCancel(context.Background())
	c := &connection{
		shouldWait:        true,
		delayedDialFinish: delayedDialContext,
		finishedDial:      cancelFunc,
		dialer:            dialer,
		closed:            make(chan struct{}),
		heartbeatInterval: websocketPingInterval,
		heartbeatTimeout:  websocketPingTimeout,
		heartbeatIdle:     websocketPingIdle,
	}
	c.markActivity()
	return c
}

func newRelayedConnectionWithDelayedDial(dialer DelayedDialerForwarded) *connectionForwarder {
	delayedDialContext, cancelFunc := context.WithCancel(context.Background())
	return &connectionForwarder{
		shouldWait:        true,
		delayedDialFinish: delayedDialContext,
		finishedDial:      cancelFunc,
		dialer:            dialer,
	}
}

func newRelayedConnection(conn io.ReadWriteCloser) *connectionForwarder {
	return &connectionForwarder{
		ReadWriteCloser: conn,
		shouldWait:      false,
	}
}

// Read implements net.Conn.Read()
func (c *connection) Read(b []byte) (int, error) {
	for {
		reader, err := c.getReader()
		if err != nil {
			return 0, err
		}

		nBytes, err := reader.Read(b)
		if nBytes > 0 {
			c.markActivity()
		}
		if errors.Cause(err) == io.EOF {
			c.reader = nil
			continue
		}
		return nBytes, err
	}
}

func (c *connection) getReader() (io.Reader, error) {
	if c.shouldWait {
		<-c.delayedDialFinish.Done()
		if c.conn == nil {
			return nil, newError("unable to read delayed dial websocket connection as it do not exist")
		}
	}
	if c.reader != nil {
		return c.reader, nil
	}

	_, reader, err := c.conn.NextReader()
	if err != nil {
		return nil, err
	}
	c.reader = reader
	return reader, nil
}

// Write implements io.Writer.
func (c *connection) Write(b []byte) (int, error) {
	c.markActivity()
	if c.shouldWait {
		var err error
		c.conn, err = c.dialer.Dial(b)
		if err != nil {
			c.finishedDial()
			return 0, newError("Unable to proceed with delayed write").Base(err)
		}
		c.remoteAddr = c.conn.RemoteAddr()
		c.shouldWait = false
		c.markActivity()
		c.startHeartbeat()
		c.finishedDial()
		return len(b), nil
	}
	if err := c.conn.WriteMessage(websocket.BinaryMessage, b); err != nil {
		return 0, err
	}
	return len(b), nil
}

func (c *connection) markActivity() {
	c.lastActivity.Store(time.Now().UnixNano())
}

func (c *connection) idleFor() time.Duration {
	return time.Since(time.Unix(0, c.lastActivity.Load()))
}

func (c *connection) WriteMultiBuffer(mb buf.MultiBuffer) error {
	c.markActivity()
	if c.shouldWait {
		// Delayed dial: the first Write performs the dial and carries the first
		// buffer as early data, so keep the original per-buffer path here.
		mb = buf.Compact(mb)
		mb, err := buf.WriteMultiBuffer(c, mb)
		buf.ReleaseMulti(mb)
		return err
	}
	if len(mb) == 0 {
		return nil
	}

	// Write all buffers as a single WebSocket message instead of one message
	// per 2KB buffer. WebSocket message boundaries are transparent to the
	// v2ray stream, so this only reduces framing and syscall overhead.
	w, err := c.conn.NextWriter(websocket.BinaryMessage)
	if err != nil {
		buf.ReleaseMulti(mb)
		return err
	}
	for _, b := range mb {
		if _, err := w.Write(b.Bytes()); err != nil {
			_ = w.Close()
			buf.ReleaseMulti(mb)
			return err
		}
	}
	err = w.Close()
	buf.ReleaseMulti(mb)
	return err
}

func (c *connection) startHeartbeat() {
	if c.conn == nil {
		return
	}
	interval := c.heartbeatInterval
	if interval <= 0 {
		interval = websocketPingInterval
	}
	timeout := c.heartbeatTimeout
	if timeout <= 0 {
		timeout = websocketPingTimeout
	}
	idle := c.heartbeatIdle
	if idle <= 0 {
		idle = websocketPingIdle
	}
	c.heartbeatOnce.Do(func() {
		pong := make(chan struct{}, 1)
		c.conn.SetPongHandler(func(string) error {
			c.markActivity()
			select {
			case pong <- struct{}{}:
			default:
			}
			return nil
		})
		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-c.closed:
					return
				case <-ticker.C:
					if c.idleFor() < idle {
						continue
					}
					// Discard any pong left over from an earlier heartbeat; only
					// a pong arriving after this ping proves the path is alive.
					select {
					case <-pong:
					default:
					}
					if err := c.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(timeout)); err != nil {
						newError("failed to send websocket ping").Base(err).AtWarning().WriteToLog()
						c.forceClose()
						return
					}
					timer := time.NewTimer(timeout)
					select {
					case <-pong:
						if !timer.Stop() {
							select {
							case <-timer.C:
							default:
							}
						}
					case <-timer.C:
						// Prefer a pong that raced with the timer.
						select {
						case <-pong:
							continue
						default:
						}
						newError("websocket ping timeout").AtWarning().WriteToLog()
						c.forceClose()
						return
					case <-c.closed:
						if !timer.Stop() {
							select {
							case <-timer.C:
							default:
							}
						}
						return
					}
				}
			}
		}()
	})
}

// forceClose tears down the underlying connection without waiting for a
// graceful WebSocket close. It is used when a heartbeat detects a dead path.
func (c *connection) forceClose() {
	c.closeOnce.Do(func() {
		close(c.closed)
	})
	if c.conn != nil {
		_ = c.conn.Close()
	}
}

func (c *connection) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
	})
	if c.shouldWait {
		<-c.delayedDialFinish.Done()
		if c.conn == nil {
			return newError("unable to close delayed dial websocket connection as it do not exist")
		}
	}
	var errors []interface{}
	if err := c.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second*5)); err != nil {
		errors = append(errors, err)
	}
	if err := c.conn.Close(); err != nil {
		errors = append(errors, err)
	}
	if len(errors) > 0 {
		return newError("failed to close connection").Base(newError(serial.Concat(errors...)))
	}
	return nil
}

func (c *connection) LocalAddr() net.Addr {
	if c.shouldWait {
		<-c.delayedDialFinish.Done()
		if c.conn == nil {
			newError("websocket transport is not materialized when LocalAddr() is called").AtWarning().WriteToLog()
			return &net.UnixAddr{
				Name: "@placeholder",
				Net:  "unix",
			}
		}
	}
	return c.conn.LocalAddr()
}

func (c *connection) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *connection) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

func (c *connection) SetReadDeadline(t time.Time) error {
	if c.shouldWait {
		<-c.delayedDialFinish.Done()
		if c.conn == nil {
			newError("websocket transport is not materialized when SetReadDeadline() is called").AtWarning().WriteToLog()
			return nil
		}
	}
	return c.conn.SetReadDeadline(t)
}

func (c *connection) SetWriteDeadline(t time.Time) error {
	if c.shouldWait {
		<-c.delayedDialFinish.Done()
		if c.conn == nil {
			newError("websocket transport is not materialized when SetWriteDeadline() is called").AtWarning().WriteToLog()
			return nil
		}
	}
	return c.conn.SetWriteDeadline(t)
}

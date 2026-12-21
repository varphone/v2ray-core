package tunnel

import (
	"net"
	"testing"
	"time"
)

type firstByteTestConn struct {
	readData []byte
	writes   int
}

func (c *firstByteTestConn) Read(p []byte) (int, error) {
	n := copy(p, c.readData)
	c.readData = c.readData[n:]
	return n, nil
}

func (c *firstByteTestConn) Write(p []byte) (int, error) {
	c.writes++
	return len(p), nil
}

func (c *firstByteTestConn) Close() error                       { return nil }
func (c *firstByteTestConn) LocalAddr() net.Addr                { return firstByteTestAddr("local") }
func (c *firstByteTestConn) RemoteAddr() net.Addr               { return firstByteTestAddr("remote") }
func (c *firstByteTestConn) SetDeadline(t time.Time) error      { return nil }
func (c *firstByteTestConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *firstByteTestConn) SetWriteDeadline(t time.Time) error { return nil }

type firstByteTestAddr string

func (a firstByteTestAddr) Network() string { return "tcp" }
func (a firstByteTestAddr) String() string  { return string(a) }

func TestMeteredConnFirstByteUsesRemoteDirection(t *testing.T) {
	client := &tunnelClient{}
	conn := &firstByteTestConn{readData: []byte("SSH-2.0-test\r\n")}
	metered := &meteredConn{Conn: conn, client: client, start: time.Now().Add(-10 * time.Millisecond)}

	buf := make([]byte, 64)
	if n, err := metered.Read(buf); err != nil || n == 0 {
		t.Fatalf("read failed: n=%d err=%v", n, err)
	}
	if client.latencySamples != 0 {
		t.Fatalf("local input recorded a first-byte sample: %d", client.latencySamples)
	}

	if n, err := metered.Write([]byte("SSH-2.0-remote\r\n")); err != nil || n == 0 {
		t.Fatalf("write failed: n=%d err=%v", n, err)
	}
	if client.latencySamples != 1 {
		t.Fatalf("remote response samples=%d, want 1", client.latencySamples)
	}
	if client.lastLatencyNs <= 0 {
		t.Fatalf("unexpected first-byte latency: %d", client.lastLatencyNs)
	}

	if _, err := metered.Write([]byte("more remote data")); err != nil {
		t.Fatal(err)
	}
	if client.latencySamples != 1 {
		t.Fatalf("additional writes added a sample: %d", client.latencySamples)
	}
}

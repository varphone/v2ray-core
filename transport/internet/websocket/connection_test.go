package websocket_test

import (
	"bytes"
	"context"
	stdnet "net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/v2fly/v2ray-core/v5/common"
	"github.com/v2fly/v2ray-core/v5/common/buf"
	v2net "github.com/v2fly/v2ray-core/v5/common/net"
	"github.com/v2fly/v2ray-core/v5/transport/internet"
	v2ws "github.com/v2fly/v2ray-core/v5/transport/internet/websocket"
)

func TestWriteMultiBufferCoalescesMessage(t *testing.T) {
	type result struct {
		data []byte
		err  error
	}
	resultCh := make(chan result, 1)
	upgrader := gws.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			resultCh <- result{err: err}
			return
		}
		defer c.Close()
		_, data, err := c.ReadMessage()
		resultCh <- result{data: data, err: err}
	}))
	defer srv.Close()

	host, portStr, err := stdnet.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatal(err)
	}
	streamSettings := &internet.MemoryStreamConfig{
		ProtocolName:     "websocket",
		ProtocolSettings: &v2ws.Config{Path: "/"},
	}
	conn, err := v2ws.Dial(context.Background(), v2net.TCPDestination(v2net.ParseAddress(host), v2net.Port(port)), streamSettings)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var expected []byte
	mb := make(buf.MultiBuffer, 0, 3)
	for i := 0; i < 3; i++ {
		payload := bytes.Repeat([]byte{byte('a' + i)}, 1000)
		b := buf.New()
		common.Must2(b.Write(payload))
		mb = append(mb, b)
		expected = append(expected, payload...)
	}
	if err := conn.(buf.Writer).WriteMultiBuffer(mb); err != nil {
		t.Fatal(err)
	}

	select {
	case res := <-resultCh:
		if res.err != nil {
			t.Fatal(res.err)
		}
		if !bytes.Equal(res.data, expected) {
			t.Fatalf("received %d bytes, want %d bytes with identical content", len(res.data), len(expected))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a WebSocket message")
	}
}

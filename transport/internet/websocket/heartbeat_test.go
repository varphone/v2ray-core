package websocket

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
)

func TestConnectionSendsIdlePing(t *testing.T) {
	pingCh := make(chan struct{}, 1)
	upgrader := gws.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		c.SetPingHandler(func(data string) error {
			select {
			case pingCh <- struct{}{}:
			default:
			}
			return c.WriteControl(gws.PongMessage, []byte(data), time.Now().Add(time.Second))
		})
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	dialer := gws.Dialer{HandshakeTimeout: 2 * time.Second}
	wsConn, _, err := dialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := &connection{
		conn:              wsConn,
		closed:            make(chan struct{}),
		heartbeatInterval: 20 * time.Millisecond,
		heartbeatTimeout:  time.Second,
		heartbeatIdle:     time.Millisecond,
	}
	c.startHeartbeat()
	defer c.Close()

	readErr := make(chan error, 1)
	go func() {
		for {
			if _, _, err := wsConn.ReadMessage(); err != nil {
				readErr <- err
				return
			}
		}
	}()

	select {
	case <-pingCh:
	case <-time.After(2 * time.Second):
		t.Fatal("no WebSocket ping received")
	}
	select {
	case err := <-readErr:
		t.Fatalf("connection closed despite pong: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestConnectionClosesWhenPongMissing(t *testing.T) {
	upgrader := gws.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		// Swallow pings so the client receives no pong.
		c.SetPingHandler(func(string) error { return nil })
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	dialer := gws.Dialer{HandshakeTimeout: 2 * time.Second}
	wsConn, _, err := dialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := &connection{
		conn:              wsConn,
		closed:            make(chan struct{}),
		heartbeatInterval: 20 * time.Millisecond,
		heartbeatTimeout:  100 * time.Millisecond,
		heartbeatIdle:     time.Millisecond,
	}
	c.startHeartbeat()
	defer c.Close()

	readErr := make(chan error, 1)
	go func() {
		for {
			if _, _, err := wsConn.ReadMessage(); err != nil {
				readErr <- err
				return
			}
		}
	}()

	select {
	case <-readErr:
	case <-time.After(2 * time.Second):
		t.Fatal("connection stayed open without a pong")
	}
}

package mux

import (
	"sync"
	"testing"
	"time"

	"github.com/v2fly/v2ray-core/v5/common"
	"github.com/v2fly/v2ray-core/v5/common/buf"
	"github.com/v2fly/v2ray-core/v5/common/net"
	"github.com/v2fly/v2ray-core/v5/common/protocol"
	"github.com/v2fly/v2ray-core/v5/transport/pipe"
)

type countWriter struct {
	mu sync.Mutex
	n  int
}

func (w *countWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	w.mu.Lock()
	w.n += int(mb.Len())
	w.mu.Unlock()
	buf.ReleaseMulti(mb)
	return nil
}

func TestSessionFlowSendWindow(t *testing.T) {
	inReader, inWriter := pipe.New(pipe.WithoutSizeLimit())
	_, outWriter := pipe.New(pipe.WithoutSizeLimit())
	defer inWriter.Close()
	defer outWriter.Close()

	s := &Session{
		ID:           1,
		input:        inReader,
		output:       outWriter,
		transferType: protocol.TransferTypeStream,
	}
	w := &countWriter{}
	s.initFlow(w)
	defer s.Close()

	writer := NewWriter(1, net.TCPDestination(net.DomainAddress("example.com"), 80), w, protocol.TransferTypeStream)
	writer.flowControl = s.flow

	write := func() error {
		mb := make(buf.MultiBuffer, 0, 4)
		for i := 0; i < 4; i++ {
			b := buf.New()
			common.Must2(b.Write(bytesOf('x', buf.Size)))
			mb = append(mb, b)
		}
		return writer.WriteMultiBuffer(mb)
	}

	// Before the peer advertises flow control, writes must not be blocked for
	// backward compatibility with older mux implementations.
	if err := write(); err != nil {
		t.Fatal(err)
	}

	s.addSendCredit(8 * 1024)
	if err := write(); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		done <- write()
	}()
	select {
	case err := <-done:
		t.Fatalf("write should have waited for a window update, got %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	s.addSendCredit(4 * 1024)
	select {
	case err := <-done:
		t.Fatalf("write should still wait for the rest of the window, got %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	s.addSendCredit(4 * 1024)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("write did not resume after window update")
	}
}

func bytesOf(b byte, n int) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = b
	}
	return p
}

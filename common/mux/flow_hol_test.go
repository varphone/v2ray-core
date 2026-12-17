package mux_test

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/v2fly/v2ray-core/v5/common"
	"github.com/v2fly/v2ray-core/v5/common/buf"
	"github.com/v2fly/v2ray-core/v5/common/mux"
	"github.com/v2fly/v2ray-core/v5/common/net"
	"github.com/v2fly/v2ray-core/v5/common/protocol"
	"github.com/v2fly/v2ray-core/v5/common/session"
	"github.com/v2fly/v2ray-core/v5/transport"
	"github.com/v2fly/v2ray-core/v5/transport/pipe"
)

type blockingWriter struct {
	started   chan struct{}
	closed    chan struct{}
	startOnce sync.Once
	closeOnce sync.Once
}

func (w *blockingWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	buf.ReleaseMulti(mb)
	w.startOnce.Do(func() { close(w.started) })
	<-w.closed
	return io.ErrClosedPipe
}

func (w *blockingWriter) Close() error {
	w.closeOnce.Do(func() { close(w.closed) })
	return nil
}

type captureWriter struct {
	ch chan []byte
}

func (w *captureWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	data := make([]byte, 0, mb.Len())
	for _, b := range mb {
		data = append(data, b.Bytes()...)
	}
	buf.ReleaseMulti(mb)
	select {
	case w.ch <- data:
	default:
	}
	return nil
}

func TestClientWorkerSlowSessionDoesNotBlockOthers(t *testing.T) {
	upReader, upWriter := pipe.New(pipe.WithoutSizeLimit())
	_, downWriter := pipe.New(pipe.WithoutSizeLimit())
	defer upWriter.Close()
	defer downWriter.Close()

	worker, err := mux.NewClientWorker(transport.Link{Reader: upReader, Writer: downWriter}, mux.ClientStrategy{MaxConcurrency: 8})
	if err != nil {
		t.Fatal(err)
	}

	slowInReader, slowInWriter := pipe.New(pipe.WithoutSizeLimit())
	fastInReader, fastInWriter := pipe.New(pipe.WithoutSizeLimit())
	defer slowInWriter.Close()
	defer fastInWriter.Close()
	slowOut := &blockingWriter{started: make(chan struct{}), closed: make(chan struct{})}
	defer slowOut.Close()
	fastOut := &captureWriter{ch: make(chan []byte, 1)}

	ctx := session.ContextWithOutbound(context.Background(), &session.Outbound{
		Target: net.TCPDestination(net.DomainAddress("example.com"), 80),
	})
	if !worker.Dispatch(ctx, &transport.Link{Reader: slowInReader, Writer: slowOut}) {
		t.Fatal("failed to dispatch slow session")
	}
	if !worker.Dispatch(ctx, &transport.Link{Reader: fastInReader, Writer: fastOut}) {
		t.Fatal("failed to dispatch fast session")
	}

	slowWriter := mux.NewResponseWriter(1, upWriter, protocol.TransferTypeStream)
	slowMB := make(buf.MultiBuffer, 0, 4)
	for i := 0; i < 4; i++ {
		b := buf.New()
		common.Must2(b.Write(bytes.Repeat([]byte{'s'}, buf.Size)))
		slowMB = append(slowMB, b)
	}
	if err := slowWriter.WriteMultiBuffer(slowMB); err != nil {
		t.Fatal(err)
	}

	fastWriter := mux.NewResponseWriter(2, upWriter, protocol.TransferTypeStream)
	fb := buf.New()
	common.Must2(fb.Write([]byte("fast-data")))
	if err := fastWriter.WriteMultiBuffer(buf.MultiBuffer{fb}); err != nil {
		t.Fatal(err)
	}

	select {
	case <-slowOut.started:
	case <-time.After(2 * time.Second):
		t.Fatal("slow session never started delivery")
	}

	select {
	case data := <-fastOut.ch:
		if string(data) != "fast-data" {
			t.Fatalf("fast session got %q", data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("fast session was blocked by slow session")
	}
}

type gatedCaptureWriter struct {
	started   chan struct{}
	gate      chan struct{}
	ch        chan []byte
	startOnce sync.Once
}

func (w *gatedCaptureWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	w.startOnce.Do(func() { close(w.started) })
	<-w.gate
	data := make([]byte, 0, mb.Len())
	for _, b := range mb {
		data = append(data, b.Bytes()...)
	}
	buf.ReleaseMulti(mb)
	select {
	case w.ch <- data:
	default:
	}
	return nil
}

func TestClientWorkerDrainsQueuedDataOnSessionEnd(t *testing.T) {
	upReader, upWriter := pipe.New(pipe.WithoutSizeLimit())
	_, downWriter := pipe.New(pipe.WithoutSizeLimit())
	defer upWriter.Close()
	defer downWriter.Close()

	worker, err := mux.NewClientWorker(transport.Link{Reader: upReader, Writer: downWriter}, mux.ClientStrategy{MaxConcurrency: 8})
	if err != nil {
		t.Fatal(err)
	}

	inReader, inWriter := pipe.New(pipe.WithoutSizeLimit())
	defer inWriter.Close()
	out := &gatedCaptureWriter{started: make(chan struct{}), gate: make(chan struct{}), ch: make(chan []byte, 4)}
	ctx := session.ContextWithOutbound(context.Background(), &session.Outbound{
		Target: net.TCPDestination(net.DomainAddress("example.com"), 80),
	})
	if !worker.Dispatch(ctx, &transport.Link{Reader: inReader, Writer: out}) {
		t.Fatal("failed to dispatch session")
	}

	writer := mux.NewResponseWriter(1, upWriter, protocol.TransferTypeStream)
	mb := make(buf.MultiBuffer, 0, 4)
	for i := 0; i < 4; i++ {
		b := buf.New()
		common.Must2(b.Write(bytes.Repeat([]byte{'z'}, buf.Size)))
		mb = append(mb, b)
	}
	if err := writer.WriteMultiBuffer(mb); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case <-out.started:
	case <-time.After(2 * time.Second):
		t.Fatal("delivery never started")
	}
	close(out.gate)

	total := 0
	deadline := time.After(2 * time.Second)
	for total < 4*buf.Size {
		select {
		case data := <-out.ch:
			total += len(data)
		case <-deadline:
			t.Fatalf("delivered %d bytes, want %d", total, 4*buf.Size)
		}
	}
}

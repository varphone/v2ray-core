package mux

import (
	"io"
	"sync"

	"github.com/v2fly/v2ray-core/v5/common"
	"github.com/v2fly/v2ray-core/v5/common/buf"
	"github.com/v2fly/v2ray-core/v5/common/protocol"
)

const (
	// initialSessionWindow is the amount of data a sender may put in flight
	// for one session before it needs a window update from the receiver.
	initialSessionWindow int64 = 2 * 1024 * 1024
	// sessionDeliveryLimit bounds the per-session delivery queue. It leaves
	// room for data sent before the peer starts honoring window updates.
	sessionDeliveryLimit int64 = 6 * 1024 * 1024
	// creditReserve keeps enough send window available that the sender never
	// waits for a window update while the receiver is actively draining. This
	// lets credits be batched into large updates instead of one per buffer.
	creditReserve int64 = 512 * 1024
	// deliveryBatchSize bounds how much queued data is handed to the local
	// output in one write, keeping output-pipe overshoot small.
	deliveryBatchSize int64 = 128 * 1024
)

// sessionFlow decouples frame parsing from writing a session's data to its
// local output and implements per-session send windows. Without the window,
// the shared mux reader would have to block on a slow session's output and
// stall every other session on the same mux connection.
type sessionFlow struct {
	streamWriter buf.Writer

	mu                  sync.Mutex
	cond                *sync.Cond
	queue               []buf.MultiBuffer
	queueBytes          int64
	receivedBytes       int64
	creditedBytes       int64
	deliveredUncredited int64
	closing             bool
	closed              bool
	windowEnabled       bool
	windowCredit        int64
}

type flowWriter struct {
	flow *sessionFlow
}

func (w *flowWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	return w.flow.enqueue(mb)
}

func (f *sessionFlow) isClosing() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closing || f.closed
}

func (f *sessionFlow) addCredit(delta uint32) {
	f.mu.Lock()
	if f.closed || f.closing {
		f.mu.Unlock()
		return
	}
	f.windowEnabled = true
	f.windowCredit += int64(delta)
	f.cond.Broadcast()
	f.mu.Unlock()
}

func (f *sessionFlow) waitForSend(size int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for {
		if f.closed || f.closing {
			return io.ErrClosedPipe
		}
		if !f.windowEnabled || f.windowCredit >= size {
			if f.windowEnabled {
				f.windowCredit -= size
			}
			return nil
		}
		f.cond.Wait()
	}
}

func (f *sessionFlow) enqueue(mb buf.MultiBuffer) error {
	f.mu.Lock()
	for !f.closing && !f.closed && f.queueBytes >= sessionDeliveryLimit {
		f.cond.Wait()
	}
	if f.closing || f.closed {
		f.mu.Unlock()
		buf.ReleaseMulti(mb)
		return io.ErrClosedPipe
	}
	size := int64(mb.Len())
	f.queue = append(f.queue, mb)
	f.queueBytes += size
	f.receivedBytes += size
	f.cond.Broadcast()
	f.mu.Unlock()
	return nil
}

func (f *sessionFlow) completeDelivery(size int64) uint32 {
	f.mu.Lock()
	f.queueBytes -= size
	if f.queueBytes < 0 {
		f.queueBytes = 0
	}
	if f.closing || f.closed {
		f.deliveredUncredited = 0
		f.cond.Broadcast()
		f.mu.Unlock()
		return 0
	}
	f.deliveredUncredited += size
	var credit uint32
	if f.receivedBytes-f.creditedBytes >= initialSessionWindow-creditReserve && f.deliveredUncredited > 0 {
		credit = uint32(f.deliveredUncredited)
		f.deliveredUncredited = 0
		f.creditedBytes += int64(credit)
	}
	f.cond.Broadcast()
	f.mu.Unlock()
	return credit
}

func (f *sessionFlow) startGracefulClose() {
	f.mu.Lock()
	if f.closing || f.closed {
		f.mu.Unlock()
		return
	}
	f.closing = true
	f.cond.Broadcast()
	f.mu.Unlock()
}

func (f *sessionFlow) forceClose() {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	f.closed = true
	f.closing = true
	queue := f.queue
	f.queue = nil
	f.queueBytes = 0
	f.cond.Broadcast()
	f.mu.Unlock()
	for _, mb := range queue {
		buf.ReleaseMulti(mb)
	}
}

func (s *Session) initFlow(streamWriter buf.Writer) {
	f := &sessionFlow{
		streamWriter: streamWriter,
	}
	f.cond = sync.NewCond(&f.mu)
	s.flow = f
	go s.deliver()
}

func (s *Session) addSendCredit(delta uint32) {
	if s.flow != nil {
		s.flow.addCredit(delta)
	}
}

func (s *Session) sendInitialWindow() error {
	if s.flow == nil || s.flow.streamWriter == nil || s.flow.isClosing() {
		return nil
	}
	return writeWindowUpdate(s.flow.streamWriter, s.ID, uint32(initialSessionWindow))
}

func (s *Session) notifyRemoteEnd() {
	if s.flow == nil || s.flow.streamWriter == nil {
		return
	}
	writer := NewResponseWriter(s.ID, s.flow.streamWriter, s.transferType)
	_ = writer.Close()
}

// CloseGracefully stops accepting new data and lets the delivery goroutine
// drain already queued data to the local output before the session closes.
func (s *Session) CloseGracefully() {
	if s.flow == nil {
		_ = s.Close()
		return
	}
	s.flow.startGracefulClose()
	common.Interrupt(s.input)
}

// enqueueFrame moves one frame's payload from the shared mux stream into the
// session delivery queue without waiting for the local output.
func (s *Session) enqueueFrame(reader buf.Reader) error {
	if s.flow == nil {
		return buf.Copy(reader, s.output)
	}
	err := buf.Copy(reader, &flowWriter{flow: s.flow})
	if err == nil {
		return nil
	}
	if !buf.IsWriteError(err) {
		return err
	}
	if s.flow.isClosing() {
		return buf.Copy(reader, buf.Discard)
	}
	newError("failed to write to downstream. closing session ", s.ID).Base(err).WriteToLog()
	s.notifyRemoteEnd()
	common.Interrupt(s.input)
	_ = s.Close()
	return buf.Copy(reader, buf.Discard)
}

func (s *Session) deliver() {
	defer func() {
		_ = s.Close()
	}()
	f := s.flow
	for {
		f.mu.Lock()
		for len(f.queue) == 0 && !f.closing && !f.closed {
			f.cond.Wait()
		}
		if f.closed {
			f.mu.Unlock()
			return
		}
		if len(f.queue) == 0 && f.closing {
			f.mu.Unlock()
			return
		}
		take := 0
		var batchBytes int64
		for take < len(f.queue) {
			frameBytes := int64(f.queue[take].Len())
			if take > 0 && batchBytes+frameBytes > deliveryBatchSize {
				break
			}
			batchBytes += frameBytes
			take++
		}
		frames := make([]buf.MultiBuffer, take)
		copy(frames, f.queue[:take])
		for i := 0; i < take; i++ {
			f.queue[i] = nil
		}
		f.queue = f.queue[take:]
		f.mu.Unlock()

		var size int
		if s.transferType == protocol.TransferTypePacket {
			var err error
			size, err = s.writePackets(frames)
			if err != nil {
				s.handleDeliveryError(err)
				return
			}
		} else {
			merged := make(buf.MultiBuffer, 0, len(frames)*4)
			for _, mb := range frames {
				size += int(mb.Len())
				merged = append(merged, mb...)
			}
			if err := s.output.WriteMultiBuffer(merged); err != nil {
				s.handleDeliveryError(err)
				return
			}
		}
		if size == 0 {
			continue
		}
		if credit := f.completeDelivery(int64(size)); credit > 0 {
			_ = writeWindowUpdate(f.streamWriter, s.ID, credit)
		}
	}
}

func (s *Session) handleDeliveryError(err error) {
	if s.flow != nil && s.flow.isClosing() {
		return
	}
	newError("failed to write to downstream. closing session ", s.ID).Base(err).WriteToLog()
	s.notifyRemoteEnd()
	common.Interrupt(s.input)
}

// writePackets writes every buffer as an individual packet and returns the
// number of bytes written.
func (s *Session) writePackets(frames []buf.MultiBuffer) (int, error) {
	written := 0
	for idx, mb := range frames {
		for !mb.IsEmpty() {
			var b *buf.Buffer
			mb, b = buf.SplitFirst(mb)
			if b == nil {
				break
			}
			written += int(b.Len())
			if err := s.output.WriteMultiBuffer(buf.MultiBuffer{b}); err != nil {
				buf.ReleaseMulti(mb)
				for _, rest := range frames[idx+1:] {
					buf.ReleaseMulti(rest)
				}
				return written, err
			}
		}
	}
	return written, nil
}

func writeWindowUpdate(writer buf.Writer, id uint16, delta uint32) error {
	if writer == nil {
		return nil
	}
	meta := FrameMetadata{
		SessionID:     id,
		SessionStatus: SessionStatusKeepAlive,
		Option:        OptionWindow,
		Window:        delta,
	}
	b := buf.New()
	if err := meta.WriteTo(b); err != nil {
		b.Release()
		return err
	}
	return writer.WriteMultiBuffer(buf.MultiBuffer{b})
}

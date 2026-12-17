package mux_test

import (
	"bytes"
	"testing"

	"github.com/v2fly/v2ray-core/v5/common"
	"github.com/v2fly/v2ray-core/v5/common/buf"
	"github.com/v2fly/v2ray-core/v5/common/mux"
)

func TestFrameWindowUpdateRoundTrip(t *testing.T) {
	frame := mux.FrameMetadata{
		SessionID:     7,
		SessionStatus: mux.SessionStatusKeepAlive,
		Option:        mux.OptionWindow,
		Window:        0x11223344,
	}
	b := buf.New()
	defer b.Release()
	common.Must(frame.WriteTo(b))

	var got mux.FrameMetadata
	if err := got.Unmarshal(bytes.NewReader(b.Bytes())); err != nil {
		t.Fatal(err)
	}
	if got.SessionID != frame.SessionID || got.SessionStatus != frame.SessionStatus || got.Option != frame.Option || got.Window != frame.Window {
		t.Fatalf("got %+v, want %+v", got, frame)
	}
}

package tunnel

import (
	"bytes"
	"encoding/base64"
	"testing"
	"time"

	"github.com/v2fly/v2ray-core/v5/common/buf"
	"github.com/v2fly/v2ray-core/v5/transport/pipe"
)

func TestTokenSignVerify(t *testing.T) {
	key := bytes.Repeat([]byte{0x42}, 32)
	now := time.Now()
	token, err := SignToken(key, TokenPayload{
		PairID:    "office-home",
		NodeID:    "office",
		ExpiresAt: now.Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := VerifyToken(key, token, now)
	if err != nil {
		t.Fatal(err)
	}
	if payload.PairID != "office-home" || payload.NodeID != "office" {
		t.Fatalf("unexpected payload: %+v", payload)
	}

	if _, err := VerifyToken(bytes.Repeat([]byte{0x24}, 32), token, now); err == nil {
		t.Fatal("wrong key accepted")
	}
	if _, err := VerifyToken(key, token+"x", now); err == nil {
		t.Fatal("tampered signature accepted")
	}
	if _, err := VerifyToken(key, token, now.Add(2*time.Hour)); err == nil {
		t.Fatal("expired token accepted")
	}
	if _, err := SignToken(key, TokenPayload{PairID: "bad id", NodeID: "a"}); err == nil {
		t.Fatal("invalid pair id accepted")
	}
}

func TestAuthKeyDecode(t *testing.T) {
	raw := bytes.Repeat([]byte{0x7f}, 32)
	for _, enc := range []*base64.Encoding{base64.RawURLEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.StdEncoding} {
		key, err := DecodeAuthKey(enc.EncodeToString(raw))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(key, raw) {
			t.Fatal("decoded key mismatch")
		}
	}
	if _, err := DecodeAuthKey(base64.RawURLEncoding.EncodeToString([]byte("short"))); err == nil {
		t.Fatal("short auth key accepted")
	}
}

func TestHandshakeRoundTrip(t *testing.T) {
	upR, upW := pipe.New()
	go func() {
		_ = writeHandshake(upW, channelReverse, "signed-token")
		_ = upW.Close()
	}()
	reader := &buf.BufferedReader{Reader: upR}
	channel, token, err := readHandshake(reader)
	if err != nil {
		t.Fatal(err)
	}
	if channel != channelReverse || token != "signed-token" {
		t.Fatalf("unexpected handshake: %q %q", channel, token)
	}
	_ = reader
	_ = upR
}

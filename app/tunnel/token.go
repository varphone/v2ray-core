package tunnel

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"regexp"
	"strings"
	"time"
)

const tokenVersion = 1

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// TokenPayload is the signed identity of one tunnel node.
type TokenPayload struct {
	Version   int    `json:"v"`
	PairID    string `json:"p"`
	NodeID    string `json:"n"`
	IssuedAt  int64  `json:"iat"`
	ExpiresAt int64  `json:"exp,omitempty"`
	Nonce     string `json:"r,omitempty"`
}

// ValidateName reports whether a pair, node or service identifier is safe to
// carry in the compact tunnel protocol.
func ValidateName(name string) bool {
	return idPattern.MatchString(name)
}

func ValidateServiceName(name string) bool {
	return idPattern.MatchString(name)
}

// DecodeAuthKey decodes a base64 encoded HMAC key.
func DecodeAuthKey(encoded string) ([]byte, error) {
	if encoded == "" {
		return nil, newError("tunnel authKey is empty")
	}
	var lastErr error
	for _, enc := range []*base64.Encoding{base64.RawURLEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.StdEncoding} {
		key, err := enc.DecodeString(encoded)
		if err == nil {
			if len(key) < 16 {
				return nil, newError("tunnel authKey must be at least 16 bytes")
			}
			return key, nil
		}
		lastErr = err
	}
	return nil, newError("invalid tunnel authKey").Base(lastErr)
}

// SignToken creates a base64url payload and HMAC-SHA256 signature.
func SignToken(key []byte, payload TokenPayload) (string, error) {
	if len(key) == 0 {
		return "", newError("empty auth key")
	}
	if !ValidateName(payload.PairID) || !ValidateName(payload.NodeID) {
		return "", newError("invalid pair or node id")
	}
	payload.Version = tokenVersion
	if payload.IssuedAt == 0 {
		payload.IssuedAt = time.Now().Unix()
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", newError("failed to encode token payload").Base(err)
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(raw)
	return base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

// InspectToken decodes a token payload without verifying its signature or expiry.
// It is only for diagnostics and status display; never use it for authorization.
func InspectToken(token string) (*TokenPayload, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return nil, newError("malformed pair token")
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, newError("malformed pair token payload")
	}
	var payload TokenPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, newError("invalid pair token payload").Base(err)
	}
	if payload.Version != tokenVersion || !ValidateName(payload.PairID) || !ValidateName(payload.NodeID) {
		return nil, newError("invalid pair token")
	}
	return &payload, nil
}

// VerifyToken validates the signature and expiry of a node token.
func VerifyToken(key []byte, token string, now time.Time) (*TokenPayload, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return nil, newError("malformed pair token")
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, newError("malformed pair token payload")
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, newError("malformed pair token signature")
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(raw)
	expected := mac.Sum(nil)
	if subtle.ConstantTimeCompare(sig, expected) != 1 {
		return nil, newError("invalid pair token signature")
	}
	var payload TokenPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, newError("invalid pair token payload").Base(err)
	}
	if payload.Version != tokenVersion {
		return nil, newError("unsupported pair token version")
	}
	if !ValidateName(payload.PairID) || !ValidateName(payload.NodeID) {
		return nil, newError("invalid pair or node id")
	}
	if payload.ExpiresAt > 0 && now.Unix() > payload.ExpiresAt {
		return nil, newError("pair token expired")
	}
	return &payload, nil
}

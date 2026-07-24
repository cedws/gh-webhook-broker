package broker

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"testing"

	"github.com/alecthomas/assert/v2"
)

func TestValidateEventSignature(t *testing.T) {
	payload := []byte(`{"action":"opened"}`)
	event := &Event{
		Type:    "issues",
		Header:  http.Header{"X-Hub-Signature-256": {testSignature(payload, "secret")}},
		Payload: payload,
	}

	assert.NoError(t, ValidateEventSignature(event, "secret"))
}

func TestValidateEventSignatureRejectsInvalidSignature(t *testing.T) {
	event := &Event{
		Type:    "issues",
		Header:  http.Header{"X-Hub-Signature-256": {"sha256=invalid"}},
		Payload: []byte(`{"action":"opened"}`),
	}

	assert.Error(t, ValidateEventSignature(event, "secret"))
}

func TestValidateEventSignatureRejectsMissingSignature(t *testing.T) {
	event := &Event{
		Type:    "issues",
		Header:  make(http.Header),
		Payload: []byte(`{"action":"opened"}`),
	}

	assert.Error(t, ValidateEventSignature(event, "secret"))
}

func TestValidateEventSignatureAllowsUnsignedEventWithoutSecret(t *testing.T) {
	event := &Event{
		Type:    "issues",
		Header:  make(http.Header),
		Payload: []byte(`{"action":"opened"}`),
	}

	assert.NoError(t, ValidateEventSignature(event, ""))
}

func TestWebsocketReaderRejectsInvalidSignature(t *testing.T) {
	dispatched := false
	reader := newWebsocketReader(
		RepoScope("cedws", "gh-webhook-broker"),
		"token",
		"wss://example.test",
		"secret",
		testLogger(),
		func(Event) {
			dispatched = true
		},
	)

	ack := reader.receive(wsEventReceived{
		Header: http.Header{
			"X-Github-Event":      {"push"},
			"X-Hub-Signature-256": {"sha256=invalid"},
		},
		Body: []byte(`{"ref":"refs/heads/main"}`),
	})

	assert.Equal(t, http.StatusUnauthorized, ack.Status)
	assert.False(t, dispatched)
}

func TestWebsocketReaderDispatchesValidSignature(t *testing.T) {
	payload := []byte(`{"ref":"refs/heads/main"}`)
	var dispatched Event
	reader := newWebsocketReader(
		RepoScope("cedws", "gh-webhook-broker"),
		"token",
		"wss://example.test",
		"secret",
		testLogger(),
		func(event Event) {
			dispatched = event
		},
	)

	ack := reader.receive(wsEventReceived{
		Header: http.Header{
			"X-Github-Event":      {"push"},
			"X-Hub-Signature-256": {testSignature(payload, "secret")},
		},
		Body: payload,
	})

	assert.Equal(t, http.StatusOK, ack.Status)
	assert.Equal(t, "push", dispatched.Type)
	assert.Equal(t, payload, []byte(dispatched.Payload))
}

func testSignature(payload []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)

	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

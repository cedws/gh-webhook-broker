package cmd

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/alecthomas/assert/v2"
	"go.cedwards.xyz/gh-webhook-broker/pkg/broker"
)

type fakeEventClient struct {
	event *broker.Event
	err   error
}

func (c fakeEventClient) NextEvent(context.Context) (*broker.Event, error) {
	return c.event, c.err
}

func TestBuildSubscribeRequest_MultipleReposAndOrgs(t *testing.T) {
	req, err := buildSubscribeRequest([]string{"push"}, "", []string{"cedws/test", "cedws/iapc"}, []string{"acme"})
	assert.NoError(t, err)

	assert.Equal(t, 3, len(req.Scopes))
	assert.Equal(t, broker.RepoScope("cedws", "test"), req.Scopes[0])
	assert.Equal(t, broker.RepoScope("cedws", "iapc"), req.Scopes[1])
	assert.Equal(t, broker.OrgScope("acme"), req.Scopes[2])
}

func TestForwardEvent(t *testing.T) {
	payload := []byte(`{"action":"opened"}`)
	var gotEvent, gotDelivery, gotBody string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotEvent = r.Header.Get("X-GitHub-Event")
		gotDelivery = r.Header.Get("X-GitHub-Delivery")
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		gotBody = string(body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	ev := &broker.Event{
		Type:    "issues",
		Header:  http.Header{"X-Github-Event": {"issues"}, "X-Github-Delivery": {"delivery-id"}},
		Payload: payload,
	}

	err := forwardEvent(context.Background(), server.Client(), server.URL, ev)
	assert.NoError(t, err)
	assert.Equal(t, "issues", gotEvent)
	assert.Equal(t, "delivery-id", gotDelivery)
	assert.Equal(t, string(payload), gotBody)
}

func TestForwardEvent_RejectsErrorResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	err := forwardEvent(context.Background(), server.Client(), server.URL, &broker.Event{Type: "push"})
	assert.Error(t, err)
}

func TestForwardClientHasTimeout(t *testing.T) {
	assert.Equal(t, forwardRequestTimeout, forwardHTTPClient.Timeout)
}

func TestWaitClientValidatesSignature(t *testing.T) {
	payload := []byte(`{"action":"opened"}`)
	client := fakeEventClient{event: &broker.Event{
		Type:    "issues",
		Header:  http.Header{"X-Hub-Signature-256": {signatureForTest(payload, "secret")}},
		Payload: payload,
	}}

	var output bytes.Buffer
	assert.NoError(t, streamEvents(client, "secret", clientModeWait, false, &output))
	assert.Equal(t, string(payload)+"\n", output.String())
}

func TestWaitClientSilent(t *testing.T) {
	payload := []byte(`{"action":"opened"}`)
	client := fakeEventClient{event: &broker.Event{
		Type:    "issues",
		Header:  http.Header{"X-Hub-Signature-256": {signatureForTest(payload, "secret")}},
		Payload: payload,
	}}

	var output bytes.Buffer
	assert.NoError(t, streamEvents(client, "secret", clientModeWait, true, &output))
	assert.Equal(t, "", output.String())
}

func TestWaitClientRejectsInvalidSignature(t *testing.T) {
	client := fakeEventClient{event: &broker.Event{
		Type:    "issues",
		Header:  http.Header{"X-Hub-Signature-256": {"sha256=invalid"}},
		Payload: []byte(`{"action":"opened"}`),
	}}

	assert.Error(t, streamEvents(client, "secret", clientModeWait, false, io.Discard))
}

func TestForwardClientRejectsInvalidSignatureBeforeForwarding(t *testing.T) {
	forwarded := false
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		forwarded = true
	}))
	defer server.Close()

	client := fakeEventClient{event: &broker.Event{
		Type:    "issues",
		Header:  http.Header{"X-Hub-Signature-256": {"sha256=invalid"}},
		Payload: []byte(`{"action":"opened"}`),
	}}

	assert.Error(t, forwardEvents(client, server.URL, "secret", server.Client()))
	assert.False(t, forwarded)
}

func TestStreamEventsReturnsClientError(t *testing.T) {
	expected := errors.New("done")
	client := fakeEventClient{err: expected}

	err := streamEvents(client, "secret", clientModeWait, false, io.Discard)
	assert.True(t, errors.Is(err, expected))
}

func TestBuildSubscribeRequest_RejectsMalformedRepo(t *testing.T) {
	_, err := buildSubscribeRequest([]string{"push"}, "", []string{"cedws/gh/webhook-broker"}, nil)
	assert.Error(t, err)
}

func TestBuildSubscribeRequest_RejectsNoScopes(t *testing.T) {
	_, err := buildSubscribeRequest([]string{"push"}, "", nil, nil)
	assert.Error(t, err)
}

func TestBuildSubscribeRequest_RejectsMalformedOrg(t *testing.T) {
	_, err := buildSubscribeRequest([]string{"push"}, "", nil, []string{"acme/platform"})
	assert.Error(t, err)
}

func signatureForTest(payload []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)

	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

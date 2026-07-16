package cmd

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/alecthomas/assert/v2"
	"go.cedwards.xyz/gh-webhook-broker/pkg/broker"
)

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

package broker

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

type wsEventReceived struct {
	Header http.Header `json:"Header"`
	Body   []byte      `json:"Body"`
}

type httpEventAck struct {
	Status int         `json:"Status"`
	Header http.Header `json:"Header"`
	Body   []byte      `json:"Body"`
}

type websocketReader struct {
	scope   Scope
	token   string
	wsURL   string
	secret  string
	log     *slog.Logger
	onEvent func(Event)
}

func newWebsocketReader(scope Scope, token, wsURL, secret string, log *slog.Logger, onEvent func(Event)) *websocketReader {
	return &websocketReader{
		scope:   scope,
		token:   token,
		wsURL:   wsURL,
		secret:  secret,
		log:     log,
		onEvent: onEvent,
	}
}

func (r *websocketReader) Run(ctx context.Context) error {
	const maxRetries = 3
	backoff := 2 * time.Second

	for attempt := range maxRetries {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := r.runOnce(ctx)
		if err == nil {
			return nil
		}

		if websocket.CloseStatus(err) == websocket.StatusNormalClosure {
			return nil
		}

		if websocket.CloseStatus(err) == websocket.StatusAbnormalClosure {
			r.log.Warn("websocket disconnected, retrying",
				"attempt", attempt+1,
				"backoff", backoff,
			)

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}

			backoff *= 2
			continue
		}

		return fmt.Errorf("websocket reader for %s: %w", r.scope, err)
	}

	return fmt.Errorf("websocket reader for %s exhausted retries", r.scope)
}

func (r *websocketReader) runOnce(ctx context.Context) error {
	conn, err := r.dial(ctx)
	if err != nil {
		return fmt.Errorf("dialing websocket: %w", err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "")

	r.log.Info("forwarding events from github")

	for {
		var ev wsEventReceived
		if err := wsjson.Read(ctx, conn, &ev); err != nil {
			return err
		}

		ack := r.receive(ev)
		if err := wsjson.Write(ctx, conn, &ack); err != nil {
			return fmt.Errorf("writing ack: %w", err)
		}
	}
}

func (r *websocketReader) receive(received wsEventReceived) httpEventAck {
	event := Event{
		Type:    sanitise(received.Header.Get("X-GitHub-Event")),
		Scope:   r.scope,
		Header:  received.Header.Clone(),
		Payload: received.Body,
	}
	r.log.Debug("received event", "type", event.Type, "bytes", len(event.Payload))

	if err := ValidateEventSignature(&event, r.secret); err != nil {
		r.log.Warn("rejected event", "type", event.Type, "error", err)
		return eventAck(http.StatusUnauthorized)
	}

	r.onEvent(event)

	return eventAck(http.StatusOK)
}

func eventAck(status int) httpEventAck {
	return httpEventAck{
		Status: status,
		Header: make(http.Header),
		Body:   []byte(http.StatusText(status)),
	}
}

func (r *websocketReader) dial(ctx context.Context) (*websocket.Conn, error) {
	conn, resp, err := websocket.Dial(ctx, r.wsURL, &websocket.DialOptions{
		HTTPHeader: http.Header{
			"Authorization": []string{r.token},
		},
	})
	if err != nil {
		if resp != nil {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("ws dial %s: status %d: %w", r.wsURL, resp.StatusCode, err)
		}
		return nil, err
	}

	return conn, nil
}

func sanitise(s string) string {
	if before, _, ok := strings.Cut(s, "\n"); ok {
		return before
	}
	if before, _, ok := strings.Cut(s, "\r"); ok {
		return before
	}
	return s
}

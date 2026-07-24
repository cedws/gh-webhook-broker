package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
)

const subscriberQueueSize = 16

var errSubscriberTooSlow = errors.New("subscriber is too slow")

type subscriber struct {
	events map[string]struct{}
	scopes []Scope
	filter *filter
	w      io.Writer
	queue  chan []byte
	done   chan struct{}
	stop   sync.Once
	log    *slog.Logger
}

func newSubscriber(req SubscribeRequest, w io.Writer, log *slog.Logger) (*subscriber, error) {
	f, err := compileFilter(req.Match)
	if err != nil {
		return nil, err
	}

	return &subscriber{
		events: eventSet(req.Events),
		scopes: req.Scopes,
		filter: f,
		w:      w,
		queue:  make(chan []byte, subscriberQueueSize),
		done:   make(chan struct{}),
		log:    log,
	}, nil
}

func (s *subscriber) wants(eventType string) bool {
	if len(s.events) == 0 {
		return true
	}

	if _, ok := s.events["*"]; ok {
		return true
	}

	_, ok := s.events[eventType]
	return ok
}

func (s *subscriber) matchScope(ev Event) bool {
	if len(s.scopes) == 0 {
		return true
	}

	return slices.Contains(s.scopes, ev.Scope)
}

func (s *subscriber) deliver(ev Event) error {
	if !s.matchScope(ev) || !s.wants(ev.Type) {
		return nil
	}

	ok, err := s.filter.eval(ev)
	if err != nil {
		return err
	}

	if !ok {
		return nil
	}

	msg := message{Event: newWireEvent(ev)}
	data, err := json.Marshal(&msg)
	if err != nil {
		return fmt.Errorf("marshalling event: %w", err)
	}
	data = append(data, '\n')

	select {
	case <-s.done:
		return errSubscriberTooSlow
	case s.queue <- data:
		return nil
	default:
		s.close()
		return errSubscriberTooSlow
	}
}

func (s *subscriber) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			s.close()
			return
		case <-s.done:
			return
		case data := <-s.queue:
			if err := writeAll(s.w, data); err != nil {
				s.log.Debug("subscriber writer stopped", "error", err)
				s.close()
				return
			}
		}
	}
}

func (s *subscriber) close() {
	s.stop.Do(func() {
		close(s.done)
		if closer, ok := s.w.(io.Closer); ok {
			_ = closer.Close()
		}
	})
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func (s *subscriber) desiredEvents() []string {
	if _, ok := s.events["*"]; ok {
		return []string{"*"}
	}

	return slices.Sorted(maps.Keys(s.events))
}

func (s *subscriber) scopesFor() []Scope { return s.scopes }

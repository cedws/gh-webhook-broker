package broker

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/alecthomas/assert/v2"
)

type blockingWriteCloser struct {
	closed chan struct{}
	once   sync.Once
}

func (w *blockingWriteCloser) Write([]byte) (int, error) {
	<-w.closed
	return 0, io.ErrClosedPipe
}

func (w *blockingWriteCloser) Close() error {
	w.once.Do(func() { close(w.closed) })
	return nil
}

func TestSubscriberDisconnectsWhenQueueIsFull(t *testing.T) {
	w := &blockingWriteCloser{closed: make(chan struct{})}
	sub, err := newSubscriber(SubscribeRequest{Events: []string{"push"}}, w, testLogger())
	assert.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go sub.run(ctx)

	ev := Event{Type: "push", Payload: []byte(`{}`)}
	assert.NoError(t, sub.deliver(ev))

	var deliverErr error
	for range subscriberQueueSize + 1 {
		deliverErr = sub.deliver(ev)
		if deliverErr != nil {
			break
		}
	}

	assert.True(t, errors.Is(deliverErr, errSubscriberTooSlow))
	select {
	case <-w.closed:
	default:
		t.Fatal("writer was not closed")
	}
}

package nats

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

// asyncJS records the messages it is given and answers each with err (nil: stored; errNoAnswer: never).
type asyncJS struct {
	err     error
	msgs    []*nats.Msg
	cleaned int
}

var errNoAnswer = errors.New("no answer")

func (a *asyncJS) PublishMsgAsync(msg *nats.Msg, _ ...jetstream.PublishOpt) (jetstream.PubAckFuture, error) {
	a.msgs = append(a.msgs, msg)
	f := &future{ok: make(chan *jetstream.PubAck, 1), err: make(chan error, 1)}
	switch {
	case a.err == nil:
		f.ok <- &jetstream.PubAck{}
	case a.err != errNoAnswer:
		f.err <- a.err
	}
	return f, nil
}

func (a *asyncJS) CleanupPublisher() { a.cleaned++ }

type future struct {
	jetstream.PubAckFuture
	ok  chan *jetstream.PubAck
	err chan error
}

func (f *future) Ok() <-chan *jetstream.PubAck { return f.ok }
func (f *future) Err() <-chan error            { return f.err }

// countingJS is a JetStream without a stream. It counts the streams created.
type countingJS struct {
	benchJS
	created int
}

func (c *countingJS) CreateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	c.created++
	return nil, nil
}

func newAsyncPublisher(t *testing.T, js JetStream, async AsyncJetStream) *Publisher {
	t.Helper()
	p, err := NewPublisher(js, PublisherConfig{StreamName: "OBSERVATION", PublishTimeout: 5e9, Async: async}, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// Every try gets a message of its own, because the client may still use the last one, and carries the
// caller's trace.
func TestPublishAsyncSendsANewMessageEachTime(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	}))
	js := &asyncJS{}
	p := newAsyncPublisher(t, benchJS{}, js)
	for range 2 {
		if err := p.PublishAsync(ctx, "subject", "id", []byte("data"))(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if len(js.msgs) != 2 || js.msgs[0] == js.msgs[1] {
		t.Fatalf("want two different messages, got %v", js.msgs)
	}
	for _, m := range js.msgs {
		if m.Subject != "subject" || string(m.Data) != "data" || http.Header(m.Header).Get("traceparent") == "" {
			t.Errorf("message %+v lacks the subject, the data or the trace", m)
		}
	}
}

// An event that is not valid is not sent, and its answer says so.
func TestPublishAsyncChecksTheEvent(t *testing.T) {
	js := &asyncJS{}
	p := newAsyncPublisher(t, benchJS{}, js)
	done, cancel := context.WithCancel(context.Background())
	cancel()
	for name, answer := range map[string]func(context.Context) error{
		"no subject":    p.PublishAsync(context.Background(), "", "id", []byte("data")),
		"no id":         p.PublishAsync(context.Background(), "subject", "", []byte("data")),
		"no data":       p.PublishAsync(context.Background(), "subject", "id", nil),
		"ended context": p.PublishAsync(done, "subject", "id", []byte("data")),
	} {
		if err := answer(context.Background()); err == nil || Temporary(err) {
			t.Errorf("%s: want a final error, got %v", name, err)
		}
	}
	if len(js.msgs) != 0 {
		t.Errorf("%d events were sent", len(js.msgs))
	}
}

// The answer ends with its context, but an answer that is already there counts.
func TestPublishAsyncAnswer(t *testing.T) {
	done, cancel := context.WithCancel(context.Background())
	cancel()
	if err := newAsyncPublisher(t, benchJS{}, &asyncJS{}).PublishAsync(context.Background(), "s", "id", []byte("d"))(done); err != nil {
		t.Errorf("stored: %v", err)
	}
	refused := &jetstream.APIError{Code: 400, Description: "refused"}
	if err := newAsyncPublisher(t, benchJS{}, &asyncJS{err: refused}).PublishAsync(context.Background(), "s", "id", []byte("d"))(done); !errors.Is(err, refused) {
		t.Errorf("refused: %v", err)
	}
	if err := newAsyncPublisher(t, benchJS{}, &asyncJS{err: errNoAnswer}).PublishAsync(context.Background(), "s", "id", []byte("d"))(done); !errors.Is(err, context.Canceled) {
		t.Errorf("no answer: %v", err)
	}
}

// An event no stream takes makes the publisher create the stream, for the next try.
func TestPublishAsyncRecreatesALostStream(t *testing.T) {
	js := &countingJS{}
	p := newAsyncPublisher(t, js, &asyncJS{err: jetstream.ErrNoStreamResponse})
	for range 3 {
		if err := p.PublishAsync(context.Background(), "s", "id", []byte("d"))(context.Background()); !Temporary(err) {
			t.Fatalf("want an error worth another try, got %v", err)
		}
	}
	if js.created != 2 { // once at start, once for the three events
		t.Fatalf("the stream was created %d times, want 2", js.created)
	}
}

func TestPublisherClose(t *testing.T) {
	js := &asyncJS{}
	newAsyncPublisher(t, benchJS{}, js).Close()
	if js.cleaned != 1 {
		t.Errorf("cleaned up %d times, want once", js.cleaned)
	}
	newAsyncPublisher(t, benchJS{}, nil).Close() // nothing to release
}

func TestTemporaryAndBusy(t *testing.T) {
	apiError := func(code int) error { return &jetstream.APIError{Code: code, Description: "no"} }
	for _, tc := range []struct {
		err             error
		temporary, busy bool
	}{
		{apiError(503), true, true},
		{apiError(429), true, true},
		{&jetstream.APIError{Code: 409, ErrorCode: 10158, Description: "duplicate message id is in process"}, true, true},
		{jetstream.ErrNoStreamResponse, true, false},
		{nats.ErrNoResponders, true, false},
		{jetstream.ErrStreamNotFound, true, false},
		{jetstream.ErrAsyncPublishTimeout, true, false},
		{jetstream.ErrTooManyStalledMsgs, true, false},
		{context.DeadlineExceeded, true, false},
		{nats.ErrDisconnected, true, false},
		{nats.ErrReconnectBufExceeded, true, false},
		{&net.OpError{Op: "write", Err: errors.New("broken pipe")}, true, false},
		{&jetstream.APIError{Code: 409, ErrorCode: 1, Description: "another conflict"}, false, false},
		{apiError(400), false, false},
		{apiError(500), false, false},
		{nats.ErrConnectionClosed, false, false},
		{nats.ErrConnectionDraining, false, false},
		{nats.ErrMaxPayload, false, false},
		{nats.ErrBadSubject, false, false},
		{context.Canceled, false, false},
		{errors.New("anything else"), false, false},
		{nil, false, false},
	} {
		errs := []error{tc.err}
		if tc.err != nil {
			errs = append(errs, fmt.Errorf("publisher: publish failed: %w", tc.err))
		}
		for _, err := range errs {
			if temporary, busy := Temporary(err), Busy(err); temporary != tc.temporary || busy != tc.busy {
				t.Errorf("%v: Temporary %v, Busy %v; want %v, %v", err, temporary, busy, tc.temporary, tc.busy)
			}
		}
	}
}

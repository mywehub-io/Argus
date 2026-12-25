package nats

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// AsyncJetStream is the part of jetstream.JetStream that PublishAsync uses.
type AsyncJetStream interface {
	PublishMsgAsync(msg *nats.Msg, opts ...jetstream.PublishOpt) (jetstream.PubAckFuture, error)
	CleanupPublisher()
}

// NewAsyncJetStream returns a JetStream handle on nc for PublishAsync. An event the server has not
// answered after timeout is reported as unanswered and forgotten. The caller's own handle may have no
// such limit: the client then keeps every unanswered event until the connection is lost, and once it
// has 4,000 of them it refuses new ones.
func NewAsyncJetStream(nc *nats.Conn, timeout time.Duration) (AsyncJetStream, error) {
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncTimeout(timeout))
	if err != nil {
		return nil, err
	}
	return js, nil
}

// PublishAsync hands an event to the connection and returns. answer waits for the server's
// acknowledgement, until its context ends, and must be called once. Events published one after the
// other reach the stream in that order.
//
// An event is sent once, where Publish sends some again; Temporary says whether that can help. Like
// Publish, it recreates a lost stream, for the events that follow.
func (p *Publisher) PublishAsync(ctx context.Context, subject, msgID string, data []byte) (answer func(context.Context) error) {
	ctx, span, err := startPublish(ctx, subject, msgID, data)
	var future jetstream.PubAckFuture
	if err == nil {
		// A new message every time: the client may still be reading the last one it was given.
		future, err = p.config.Async.PublishMsgAsync(newMsg(ctx, subject, data), jetstream.WithMsgID(msgID))
	}
	return func(ctx context.Context) error {
		if err == nil {
			err = answerOf(ctx, future)
		}
		if streamGone(err) {
			p.recreateStream()
		}
		endPublish(span, err)
		if err != nil {
			return fmt.Errorf("publisher: publish failed: %w", err)
		}
		return nil
	}
}

// Close releases what PublishAsync keeps on the connection: the subscription for its answers and the
// goroutine that watches the connection. Call it once no PublishAsync is under way.
func (p *Publisher) Close() {
	if p.config.Async != nil {
		p.config.Async.CleanupPublisher()
	}
}

// answerOf waits for future until ctx ends. An answer that is already there counts, ctx ended or not.
func answerOf(ctx context.Context, future jetstream.PubAckFuture) error {
	ok, failed := future.Ok(), future.Err()
	select {
	case <-ok:
		return nil
	case err := <-failed:
		return err
	default:
	}
	select {
	case <-ok:
		return nil
	case err := <-failed:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// inProcess is the server's answer to an event it already has a copy of but has not stored yet. That
// copy can still be lost, for example when the stream's leader changes.
const inProcess jetstream.ErrorCode = 10158

// Busy reports whether err is the server's answer that it cannot store an event at the moment: the
// stream is full, or the server has too much to do or a copy of the event in process. That says nothing
// against the event: the server can take the next one, or this one a moment later.
func Busy(err error) bool {
	var refused *jetstream.APIError
	return errors.As(err, &refused) && (refused.Code == http.StatusServiceUnavailable ||
		refused.Code == http.StatusTooManyRequests || refused.ErrorCode == inProcess)
}

// Temporary reports whether an event whose publish failed with err can still be stored if it is sent
// again as it is: the server is busy (Busy), did not answer or cannot be reached, or no stream takes the
// subject at the moment. Any other failure is final: the server's refusal of this event, or a connection
// that was closed for good.
func Temporary(err error) bool {
	if Busy(err) || streamGone(err) {
		return true
	}
	var network net.Error
	return errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, jetstream.ErrAsyncPublishTimeout) ||
		errors.Is(err, jetstream.ErrTooManyStalledMsgs) ||
		errors.Is(err, nats.ErrDisconnected) ||
		errors.Is(err, nats.ErrReconnectBufExceeded) ||
		errors.As(err, &network)
}

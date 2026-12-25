package nats

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/wehubfusion/Argus/pkg/event"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

// PublisherConfig holds configuration for the NATS publisher.
type PublisherConfig struct {
	StreamName     string
	StreamMaxAge   time.Duration
	StreamMaxMsgs  int64
	StreamMaxBytes int64
	PublishTimeout time.Duration
	// VerifyOnly stops the publisher creating the stream or changing its limits: it only looks
	// the stream up. A missing stream is then not an error at start; events are refused until
	// the platform creates it. A customer runner in NATS operator mode may not create streams.
	VerifyOnly bool
	// Async is what PublishAsync sends through (NewAsyncJetStream). Only PublishAsync needs it.
	Async AsyncJetStream
}

// ErrStreamMissingVerifyOnly is returned when the stream does not exist and the publisher is
// verify-only, so it may not create it.
var ErrStreamMissingVerifyOnly = errors.New("observation stream does not exist and this publisher may not create it (verify-only)")

// JetStream is the part of jetstream.JetStream the publisher uses. A jetstream.JetStream
// satisfies it; tests pass a smaller fake.
type JetStream interface {
	Stream(ctx context.Context, stream string) (jetstream.Stream, error)
	CreateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error)
	UpdateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error)
	PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

var _ JetStream = jetstream.JetStream(nil)

// Publisher handles publishing messages to NATS JetStream.
// All methods are safe for concurrent use.
type Publisher struct {
	js     JetStream
	config PublisherConfig
	logger *zap.Logger

	// ensureMu serialises recreating a lost stream; lastEnsure rate-limits it, so a burst of
	// publishes against a missing stream makes one attempt, not one each.
	ensureMu   sync.Mutex
	lastEnsure time.Time
	lastOK     bool
}

// recreateInterval is the least time between two attempts to recreate a lost stream.
const recreateInterval = 5 * time.Second

// streamReplicas is the replica count for a stream this publisher creates: NATS_STREAM_REPLICAS
// when set (3 on a three-node cluster, so the stream survives losing a node), else 1. It matches
// the other platform streams (Icarus message.StreamReplicas).
func streamReplicas() int {
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv("NATS_STREAM_REPLICAS"))); err == nil && n > 0 {
		return n
	}
	return 1
}

// NewPublisher creates a new Publisher and ensures the target stream exists.
func NewPublisher(js JetStream, config PublisherConfig, logger *zap.Logger) (*Publisher, error) {
	if js == nil {
		return nil, fmt.Errorf("jetstream cannot be nil")
	}
	if logger == nil {
		logger, _ = zap.NewProduction()
	}

	p := &Publisher{js: js, config: config, logger: logger}
	if err := p.ensureStream(); err != nil {
		if !errors.Is(err, ErrStreamMissingVerifyOnly) {
			return nil, fmt.Errorf("failed to ensure observation stream: %w", err)
		}
		// The platform creates the stream. Publishing finds it once it exists (see Publish).
		logger.Warn("Observation stream does not exist yet and this publisher may not create it; events are refused until it exists",
			zap.String("stream", config.StreamName))
	}
	return p, nil
}

// streamAPITimeout bounds each stream lookup, creation or update (the client's own default for a
// context without a deadline).
const streamAPITimeout = 5 * time.Second

// streamAPIContext is the context for one stream lookup, creation or update.
func streamAPIContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), streamAPITimeout)
}

// ensureStream creates the observation stream if it does not already exist, and brings an
// existing one to the configured limits (see ensureLimits).
func (p *Publisher) ensureStream() error {
	lookupCtx, cancelLookup := streamAPIContext()
	var streamInfo *jetstream.StreamInfo
	stream, err := p.js.Stream(lookupCtx, p.config.StreamName)
	cancelLookup()
	switch {
	case err == nil:
		streamInfo = stream.CachedInfo()
	case !errors.Is(err, jetstream.ErrStreamNotFound):
		return fmt.Errorf("failed to check stream info: %w", err)
	}

	if streamInfo != nil {
		p.logger.Info("Observation stream already exists",
			zap.String("stream", p.config.StreamName),
			zap.Uint64("messages", streamInfo.State.Msgs))
		if p.config.VerifyOnly {
			return nil
		}
		return p.ensureLimits(streamInfo.Config)
	}
	if p.config.VerifyOnly {
		return fmt.Errorf("stream %q: %w", p.config.StreamName, ErrStreamMissingVerifyOnly)
	}

	streamConfig := jetstream.StreamConfig{
		Name:     p.config.StreamName,
		Subjects: []string{event.SubjectPatternAll},
		Storage:  jetstream.FileStorage,
		// An event leaves the stream when its consumer acknowledges it, so the limits count only
		// events nobody has handled yet.
		Retention: jetstream.WorkQueuePolicy,
		Discard:   discardFor(jetstream.WorkQueuePolicy),
		MaxAge:    p.config.StreamMaxAge,
		MaxMsgs:   p.config.StreamMaxMsgs,
		MaxBytes:  p.config.StreamMaxBytes,
		Replicas:  streamReplicas(),
	}
	createCtx, cancelCreate := streamAPIContext()
	defer cancelCreate()
	if _, err := p.js.CreateStream(createCtx, streamConfig); err != nil {
		return fmt.Errorf("failed to create observation stream: %w", err)
	}

	p.logger.Info("Created observation stream",
		zap.String("stream", p.config.StreamName),
		zap.Strings("subjects", streamConfig.Subjects),
		zap.Stringer("retention", streamConfig.Retention),
		zap.Duration("max_age", streamConfig.MaxAge),
		zap.Int64("max_msgs", streamConfig.MaxMsgs),
		zap.Int64("max_bytes", streamConfig.MaxBytes))
	return nil
}

// discardFor is what a full stream of this retention does. A work queue holds only unhandled
// events, so it refuses new ones: the publisher sees the failure and counts it, where dropping the
// oldest would lose an accepted event without a trace. A stream on any other retention also holds
// events already handled, so refusing new ones would stop monitoring once it filled: its oldest go.
func discardFor(retention jetstream.RetentionPolicy) jetstream.DiscardPolicy {
	if retention == jetstream.WorkQueuePolicy {
		return jetstream.DiscardNew
	}
	return jetstream.DiscardOld
}

// ensureLimits brings an existing stream to the configured MaxMsgs and MaxBytes, and to the
// discard policy its retention needs (discardFor). Nothing else changes: a limit that is not
// configured stays as it is, and so does the retention, which NATS cannot change to or from a work
// queue. Lowering a limit below what a stream on limits retention holds drops its oldest events.
func (p *Publisher) ensureLimits(current jetstream.StreamConfig) error {
	wanted := current
	if p.config.StreamMaxMsgs > 0 {
		wanted.MaxMsgs = p.config.StreamMaxMsgs
	}
	if p.config.StreamMaxBytes > 0 {
		wanted.MaxBytes = p.config.StreamMaxBytes
	}
	wanted.Discard = discardFor(current.Retention)
	if wanted.MaxMsgs == current.MaxMsgs && wanted.MaxBytes == current.MaxBytes && wanted.Discard == current.Discard {
		return nil
	}
	ctx, cancel := streamAPIContext()
	defer cancel()
	if _, err := p.js.UpdateStream(ctx, wanted); err != nil {
		return fmt.Errorf("failed to set the observation stream's limits: %w", err)
	}
	p.logger.Info("Updated the observation stream's limits",
		zap.String("stream", p.config.StreamName),
		zap.Stringer("retention", current.Retention),
		zap.Int64("max_msgs_from", current.MaxMsgs),
		zap.Int64("max_msgs_to", wanted.MaxMsgs),
		zap.Int64("max_bytes_from", current.MaxBytes),
		zap.Int64("max_bytes_to", wanted.MaxBytes),
		zap.Stringer("discard_from", current.Discard),
		zap.Stringer("discard_to", wanted.Discard))
	return nil
}

// Publish publishes a message to JetStream with exactly-once deduplication support.
//
// It blocks until the server acknowledges receipt, the caller's context is cancelled,
// or PublishTimeout elapses — whichever comes first. No goroutines are spawned;
// backpressure is applied directly to the caller.
//
// The publish waits for its ack under publishCtx (RequestMsgWithContext inside the
// client), so cancellation is handled natively by the NATS client rather than via a
// wrapper goroutine.
//
// The caller's span (if any) is injected as a W3C traceparent into the message header, and the
// publish itself is wrapped in its own SpanKindProducer span — so a consumer that extracts the
// header continues the emitting service's trace instead of starting a disconnected root.
func (p *Publisher) Publish(ctx context.Context, subject, msgID string, data []byte) (err error) {
	ctx, span, err := startPublish(ctx, subject, msgID, data)
	defer func() { endPublish(span, err) }()
	if err != nil {
		return err
	}

	// Apply per-publish timeout as a tighter bound on the caller's context.
	publishCtx, cancel := context.WithTimeout(ctx, p.config.PublishTimeout)
	defer cancel()

	msg := newMsg(ctx, subject, data)

	// The server can drop a publish without answering it, for example while the stream's subjects or
	// its leader change. The first attempt therefore gets half the time, and a second one the rest.
	firstCtx, cancelFirst := context.WithTimeout(publishCtx, p.config.PublishTimeout/2)
	ack, err := p.js.PublishMsg(firstCtx, msg, jetstream.WithMsgID(msgID))
	cancelFirst()
	unanswered := errors.Is(err, context.DeadlineExceeded) && publishCtx.Err() == nil
	if unanswered || (streamGone(err) && p.recreateStream()) {
		// The same message ID, so a first attempt that did land is deduplicated.
		ack, err = p.js.PublishMsg(publishCtx, msg, jetstream.WithMsgID(msgID))
	}
	if err != nil {
		return fmt.Errorf("publisher: publish failed: %w", err)
	}

	if ce := p.logger.Check(zap.DebugLevel, "Published message"); ce != nil {
		ce.Write(zap.String("msg_id", msgID),
			zap.String("subject", subject),
			zap.String("stream", ack.Stream),
			zap.Uint64("sequence", ack.Sequence))
	}

	return nil
}

// startPublish checks an event and starts the span of its publish, which the returned context carries.
// The caller ends the span with endPublish, also after an error; an event that fails the check gets none.
func startPublish(ctx context.Context, subject, msgID string, data []byte) (context.Context, trace.Span, error) {
	if subject == "" {
		return ctx, nil, fmt.Errorf("publisher: subject cannot be empty")
	}
	if msgID == "" {
		return ctx, nil, fmt.Errorf("publisher: message ID cannot be empty")
	}
	if len(data) == 0 {
		return ctx, nil, fmt.Errorf("publisher: data cannot be empty")
	}
	ctx, span := otel.Tracer("argus/nats-publisher").Start(ctx, subject, trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(
		attribute.String("messaging.system", "nats"),
		attribute.String("messaging.destination.name", subject),
		attribute.String("messaging.message.id", msgID),
	))
	// Fast-path: reject immediately if the caller's context is already done.
	if err := ctx.Err(); err != nil {
		return ctx, span, fmt.Errorf("publisher: context already done: %w", err)
	}
	return ctx, span, nil
}

// endPublish ends the span of a publish that ended with err.
func endPublish(span trace.Span, err error) {
	if span == nil {
		return
	}
	if err != nil {
		span.RecordError(err)
	}
	span.End()
}

// newMsg is the message for an event, with ctx's span as its W3C traceparent.
func newMsg(ctx context.Context, subject string, data []byte) *nats.Msg {
	msg := &nats.Msg{Subject: subject, Data: data, Header: nats.Header{}}
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(http.Header(msg.Header)))
	return msg
}

// streamGone reports whether a publish failed because no stream takes its subject: the stream
// was deleted, or the server lost its store. Nothing else recreates the stream (NewPublisher
// ensures it once, at start), so until the service restarted every event was refused.
func streamGone(err error) bool {
	return errors.Is(err, jetstream.ErrNoStreamResponse) ||
		errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, jetstream.ErrStreamNotFound)
}

// recreateStream ensures the stream again, at most once per recreateInterval, and reports
// whether it now exists (within the interval, whether the last attempt made it exist). While
// JetStream itself is unavailable the check fails and the publish keeps its original error.
func (p *Publisher) recreateStream() bool {
	p.ensureMu.Lock()
	defer p.ensureMu.Unlock()
	if time.Since(p.lastEnsure) < recreateInterval {
		return p.lastOK
	}
	p.lastEnsure = time.Now()
	err := p.ensureStream()
	p.lastOK = err == nil
	if err != nil {
		p.logger.Warn("Observation stream is missing and could not be recreated (or, verify-only, is not there yet)",
			zap.String("stream", p.config.StreamName), zap.Error(err))
		return false
	}
	p.logger.Warn("Observation stream was missing; it exists again",
		zap.String("stream", p.config.StreamName))
	return true
}

package observer

import (
	"time"

	"github.com/wehubfusion/Argus/pkg/event"
)

// Options configures the Observer behavior
type Options struct {
	// StreamName is the JetStream stream name for observation events (default: event.StreamName)
	StreamName string

	// StreamMaxAge is the maximum age for messages in the stream
	// Default: 30 days
	StreamMaxAge time.Duration

	// StreamMaxMsgs is the maximum number of events in the stream. An existing stream is brought to
	// this value at start. The stream the observer creates is a work queue, which holds only the
	// events nobody has handled yet and refuses new ones when full; a stream made before that, on
	// limits retention, also holds handled events and drops its oldest.
	// Default: 3000000
	StreamMaxMsgs int64

	// StreamMaxBytes caps the stream's size on disk; a full stream does as StreamMaxMsgs says. An
	// existing stream is brought to this value at start. Without it OBSERVATION grew to 14 GB and,
	// with the other streams, filled the NATS disk (UAT incident 08/10/2026, C2).
	// Default: 4 GiB
	StreamMaxBytes int64

	// PublishTimeout is the timeout for publishing an event to JetStream. An event the server has
	// not answered after half of it is sent once more, under the same message ID. With AsyncGroupWait
	// it only bounds the wait for an answer: half of it for each try.
	// Default: 5 seconds
	PublishTimeout time.Duration

	// AsyncQueueSize turns on async mode when above 0: Emit validates and serialises the event,
	// queues it and returns without waiting for the broker. When the queue is full the event is
	// dropped and counted; Emit never blocks. 0 (default) publishes synchronously, as before.
	AsyncQueueSize int

	// AsyncWorkers is how many goroutines publish queued events. Default: 4.
	AsyncWorkers int

	// AsyncGroupWait makes async mode send events in groups: the first event of a group waits up to
	// this long for others, and they are sent together, in order. Storing them then costs the NATS
	// servers less; 10 ms is a good value. An event is stored that much later, so send the events
	// before anything that must not overtake them (SendNow).
	//
	// An event the stream did not store is sent again, and none is given up while the stream is full or
	// stores nothing: the events wait, and those that find the queue full are dropped.
	//
	// 0 (default) sends every event by itself.
	AsyncGroupWait time.Duration

	// DropLogInterval is the least time between two log lines about dropped or failed events.
	// Default: 30 seconds.
	DropLogInterval time.Duration

	// VerifyOnly stops the observer creating the observation stream or changing its limits; it
	// only looks the stream up. Events are refused (and counted as failed) while the stream is
	// missing, and published once the platform creates it. A customer runner in NATS operator
	// mode is not allowed to create or update streams. Default: false (create if missing).
	VerifyOnly bool

	// CloseFlushTimeout bounds how long Close waits for queued events to be published when the
	// caller's context has no deadline. Default: 5 seconds.
	CloseFlushTimeout time.Duration
}

// DefaultOptions returns default options for the Observer
func DefaultOptions() Options {
	return Options{
		StreamName:        event.StreamName,
		StreamMaxAge:      30 * 24 * time.Hour, // 30 days
		StreamMaxMsgs:     DefaultStreamMaxMsgs,
		StreamMaxBytes:    DefaultStreamMaxBytes,
		PublishTimeout:    5 * time.Second,
		AsyncWorkers:      4,
		DropLogInterval:   30 * time.Second,
		CloseFlushTimeout: 5 * time.Second,
	}
}

// WithAsync turns on async mode with a queue of queueSize events (see AsyncQueueSize).
func (o Options) WithAsync(queueSize int) Options {
	o.AsyncQueueSize = queueSize
	return o
}

// WithAsyncGroups makes async mode send events in groups, the first of which waits up to wait for the
// others (see AsyncGroupWait).
func (o Options) WithAsyncGroups(wait time.Duration) Options {
	o.AsyncGroupWait = wait
	return o
}

// WithVerifyOnly sets VerifyOnly.
func (o Options) WithVerifyOnly(on bool) Options {
	o.VerifyOnly = on
	return o
}

// WithStreamName sets the stream name
func (o Options) WithStreamName(name string) Options {
	o.StreamName = name
	return o
}

// WithStreamMaxAge sets the stream max age
func (o Options) WithStreamMaxAge(age time.Duration) Options {
	o.StreamMaxAge = age
	return o
}

// DefaultStreamMaxMsgs is the default StreamMaxMsgs.
const DefaultStreamMaxMsgs int64 = 3_000_000

// DefaultStreamMaxBytes is the default StreamMaxBytes, 4 GiB.
const DefaultStreamMaxBytes int64 = 4 << 30

// WithStreamMaxBytes sets the stream's size cap in bytes.
func (o Options) WithStreamMaxBytes(maxBytes int64) Options {
	o.StreamMaxBytes = maxBytes
	return o
}

// WithStreamMaxMsgs sets the stream max messages
func (o Options) WithStreamMaxMsgs(maxMsgs int64) Options {
	o.StreamMaxMsgs = maxMsgs
	return o
}

// WithPublishTimeout sets the publish timeout
func (o Options) WithPublishTimeout(timeout time.Duration) Options {
	o.PublishTimeout = timeout
	return o
}

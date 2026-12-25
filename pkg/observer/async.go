package observer

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

// queued is one serialised event waiting to be published.
type queued struct {
	ctx       context.Context
	subject   string
	id        string
	data      []byte
	eventType string
	// mark, when set, makes this no event but SendNow's mark, closed once the events queued before it
	// have been sent.
	mark chan struct{}
	// tries is how often the event failed while the stream stored others (maxTries), and storedThen
	// what asyncQueue.stored was when that was last looked at (groups.go).
	tries      int
	storedThen uint64
}

// asyncQueue publishes events on background workers so Emit never waits for the broker. A full
// queue drops the event: monitoring must never slow a workflow.
type asyncQueue struct {
	o       *observer
	ch      chan queued
	wg      sync.WaitGroup
	dropped atomic.Uint64
	failed  atomic.Uint64

	// The rest is for sending in groups (groups.go).
	turn      chan struct{}   // held by the worker that collects and sends a group
	stored    atomic.Uint64   // events the stream has stored
	unsettled atomic.Int64    // events taken from the queue and neither stored nor given up yet
	ctx       context.Context // ends when Close stops waiting
	stop      context.CancelFunc

	logMu       sync.Mutex
	lastLog     time.Time
	loggedDrop  uint64
	loggedFail  uint64
	lastHeldLog time.Time
	heldSince   time.Time // zero while the stream stores events
}

func newAsyncQueue(o *observer, opts Options) *asyncQueue {
	workers := opts.AsyncWorkers
	if workers <= 0 {
		workers = DefaultOptions().AsyncWorkers
	}
	q := &asyncQueue{o: o, ch: make(chan queued, opts.AsyncQueueSize), turn: make(chan struct{}, 1)}
	q.ctx, q.stop = context.WithCancel(context.Background())
	work := q.run
	if opts.AsyncGroupWait > 0 {
		work = q.runGroups
	}
	for i := 0; i < workers; i++ {
		q.wg.Add(1)
		go work()
	}
	return q
}

// enqueue queues e without blocking. The observer's read lock is held for the send, so Close
// (which takes the write lock to close the channel) cannot close it underneath.
func (q *asyncQueue) enqueue(ctx context.Context, e queued) {
	// The publish happens after the caller has moved on: keep its trace, drop its cancellation.
	e.ctx = context.WithoutCancel(ctx)
	q.o.mu.RLock()
	defer q.o.mu.RUnlock()
	if q.o.isClosed {
		q.dropped.Add(1)
		q.maybeLog()
		return
	}
	select {
	case q.ch <- e:
	default:
		q.dropped.Add(1)
		q.maybeLog()
	}
}

func (q *asyncQueue) run() {
	defer q.wg.Done()
	for e := range q.ch {
		if err := q.o.publisher.Publish(e.ctx, e.subject, e.id, e.data); err != nil {
			q.lose([]queued{e}, err)
		}
	}
}

// lose counts events that are not sent again after err.
func (q *asyncQueue) lose(events []queued, err error) {
	q.failed.Add(uint64(len(events)))
	q.maybeLog()
	for _, e := range events {
		q.o.logger.Debug("Argus observation event not published",
			zap.String("event_type", e.eventType), zap.String("dedupe_msg_id", e.id), zap.Error(err))
	}
}

// logInterval is the least time between two log lines of one kind.
func (q *asyncQueue) logInterval() time.Duration {
	if q.o.options.DropLogInterval > 0 {
		return q.o.options.DropLogInterval
	}
	return DefaultOptions().DropLogInterval
}

// maybeLog reports drops and failures since the last report, at most once per DropLogInterval.
func (q *asyncQueue) maybeLog() {
	q.logMu.Lock()
	defer q.logMu.Unlock()
	if time.Since(q.lastLog) < q.logInterval() {
		return
	}
	dropped, failed := q.dropped.Load(), q.failed.Load()
	q.o.logger.Warn("Argus observation events lost",
		zap.Uint64("dropped_queue_full", dropped-q.loggedDrop),
		zap.Uint64("publish_failed", failed-q.loggedFail),
		zap.Uint64("dropped_total", dropped),
		zap.Uint64("failed_total", failed),
		zap.Int("queue_size", cap(q.ch)))
	q.lastLog = time.Now()
	q.loggedDrop, q.loggedFail = dropped, failed
}

// waiting is how many events are queued or, in groups, taken from the queue and not settled yet.
func (q *asyncQueue) waiting() int64 { return int64(len(q.ch)) + q.unsettled.Load() }

// closeQueue stops new events; the caller holds the observer's write lock.
func (q *asyncQueue) closeQueue() { close(q.ch) }

// flush waits for the workers to publish what is queued, until ctx ends or, when ctx has no
// deadline, timeout passes. It returns ctx's error, or context.DeadlineExceeded, if events were
// still queued. In groups, those events are then given up.
func (q *asyncQueue) flush(ctx context.Context, timeout time.Duration) error {
	defer q.stop()
	if _, ok := ctx.Deadline(); !ok && timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	done := make(chan struct{})
	go func() {
		q.wg.Wait()
		q.o.publisher.Close()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		q.o.logger.Warn("Argus observer closed before every queued event was published",
			zap.Int64("still_queued", q.waiting()))
		return ctx.Err()
	}
}

// Stats counts events async mode did not deliver.
type Stats struct {
	// Dropped is events dropped because the queue was full, or emitted after Close.
	Dropped uint64
	// Failed is events whose publish failed and that are not sent again.
	Failed uint64
}

// StatsOf returns the async counters of an Observer made by NewObserver; zero in sync mode.
func StatsOf(obs Observer) Stats {
	o, ok := obs.(*observer)
	if !ok || o.async == nil {
		return Stats{}
	}
	return Stats{Dropped: o.async.dropped.Load(), Failed: o.async.failed.Load()}
}

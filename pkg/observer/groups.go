package observer

import (
	"context"
	"time"

	"github.com/wehubfusion/Argus/internal/nats"
	"go.uber.org/zap"
)

// Sending in groups (Options.AsyncGroupWait). A stream with replicas exchanges messages between its
// servers for every event it stores by itself, and hardly more for several events that arrive
// together. So the events a process emits within a few milliseconds of each other are sent together.

const (
	// groupSize is the most events in a group. AsyncWorkers groups can wait for their answers at once,
	// which bounds how many events a process sends ahead of a server that falls behind.
	groupSize = 64
	// maxTries is how often an event may fail, while the stream stores others, before it is given up. A
	// full stream or a busy server is no failure of the event (nats.Busy) and does not count.
	maxTries = 3
	// retryWait is the wait before events are sent again. While the stream stores nothing it doubles,
	// up to maxRetryWait: short, so that held events follow closely when the stream is back.
	retryWait    = 250 * time.Millisecond
	maxRetryWait = time.Second
)

// SendNow makes obs send the events emitted so far now, without waiting for others to join them
// (Options.AsyncGroupWait). The returned channel closes once they are handed to the NATS connection:
// what is published on that connection afterwards reaches the server after them.
//
// While the stream stores nothing the events wait, and the channel can stay open as long: a caller
// that waits for it must set its own limit. A caller that only wants its events to leave early can
// ignore it. The channel of an observer that does not send in groups is closed from the start.
func SendNow(obs Observer) <-chan struct{} {
	if o, ok := obs.(*observer); ok && o.async != nil && o.options.AsyncGroupWait > 0 {
		return o.async.sendNow()
	}
	return closedChan
}

var closedChan = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// sendNow queues a mark behind the events queued so far. The group that reaches it is sent at once.
func (q *asyncQueue) sendNow() <-chan struct{} {
	q.o.mu.RLock()
	defer q.o.mu.RUnlock()
	if q.o.isClosed {
		return closedChan
	}
	mark := make(chan struct{})
	select {
	case q.ch <- queued{mark: mark}:
		return mark
	default:
		return closedChan // a full queue is not waiting for events
	}
}

// runGroups is the loop of one worker. The workers take turns to collect a group and hand it to the
// connection, so events leave in the order they were queued. Each then waits for the answers to its own.
func (q *asyncQueue) runGroups() {
	defer q.wg.Done()
	for open := true; open; {
		var events []queued
		var marks []chan struct{}
		q.turn <- struct{}{}
		events, marks, open = q.gather()
		g := q.send(events)
		for _, m := range marks {
			close(m)
		}
		<-q.turn
		q.settle(g)
	}
}

// gather waits for an event and returns it with those that follow within AsyncGroupWait, up to
// groupSize. A mark ends the wait: the group then takes only what is already queued. open is false once
// the queue is closed and empty.
func (q *asyncQueue) gather() (events []queued, marks []chan struct{}, open bool) {
	e, open := <-q.ch
	if !open {
		return nil, nil, false
	}
	wait := time.NewTimer(q.o.options.AsyncGroupWait)
	defer wait.Stop()
	for open {
		if e.mark != nil {
			marks = append(marks, e.mark)
		} else if events = append(events, q.taken(e)); len(events) == groupSize {
			break
		}
		if len(marks) > 0 {
			select {
			case e, open = <-q.ch:
				continue
			default:
			}
			break
		}
		select {
		case e, open = <-q.ch:
			continue
		case <-wait.C:
		}
		break
	}
	return events, marks, true
}

// taken counts e as taken from the queue.
func (q *asyncQueue) taken(e queued) queued {
	q.unsettled.Add(1)
	e.storedThen = q.stored.Load()
	return e
}

// group is a number of events on their way, each with the call that waits for its answer.
type group struct {
	events  []queued
	answers []func(context.Context) error
	// storedBefore is what q.stored was when the group was sent.
	storedBefore uint64
}

func (q *asyncQueue) send(events []queued) group {
	g := group{events: events, answers: make([]func(context.Context) error, len(events)), storedBefore: q.stored.Load()}
	for i, e := range events {
		if err := q.ctx.Err(); err != nil { // Close stopped waiting: nothing more is sent
			g.answers[i] = func(context.Context) error { return err }
			continue
		}
		g.answers[i] = q.o.publisher.PublishAsync(e.ctx, e.subject, e.id, e.data)
	}
	return g
}

// settle waits for the answers to g and sends again what was not stored, until every event is stored or
// given up.
//
// While the stream stores nothing, no event is given up. They wait, the queue fills behind them, and
// only events that find it full are dropped. One event at a time is then sent, so an outage costs next
// to nothing and leaves no pile of copies to deliver when it ends. It is another event each time, from
// the queue if one waits there: those held may all be events that fail for a reason of their own
// (unstored), and must not keep the others from getting through.
func (q *asyncQueue) settle(g group) {
	var held []queued // not sent, because the stream stores nothing
	var reason error
	wait := retryWait
	for {
		left, err := q.unstored(g)
		if left = append(held, left...); len(left) == 0 {
			return
		}
		if err != nil {
			reason = err
		}
		if q.stored.Load() != g.storedBefore {
			wait = retryWait
		} else if wait > retryWait {
			q.logHeld(reason)
		}
		if !q.pause(wait) {
			q.giveUp(left, reason)
			return
		}
		n := len(left)
		if q.stored.Load() == g.storedBefore {
			left, n = q.withNext(left), 1
			wait = min(2*wait, maxRetryWait)
		}
		g, held = q.send(left[:n]), left[n:]
	}
}

// unstored waits for the answers to g and returns the events to send again, with the last reason. It
// gives up an event that was refused for good, and one that failed maxTries times while the stream
// stored others: that one fails for a reason of its own (its subject may not be allowed, say). A stream
// at its limit also stores one event and refuses the next, as its consumer makes room, but those it
// refuses are as good as those it stores, and wait for their turn.
func (q *asyncQueue) unstored(g group) (left []queued, reason error) {
	var reasons []error // why each event in left was not stored
	for i, answer := range g.answers {
		switch err := answer(q.ctx); {
		case err == nil:
			q.stored.Add(1)
			q.unsettled.Add(-1)
		case nats.Temporary(err):
			left, reasons = append(left, g.events[i]), append(reasons, err)
		default:
			q.giveUp(g.events[i:i+1], err)
		}
	}
	stored := q.stored.Load()
	if stored != g.storedBefore {
		q.logStoring()
	}
	again := left[:0]
	for i, e := range left {
		reason = reasons[i]
		if e.storedThen != stored && !nats.Busy(reason) {
			e.tries++
		}
		e.storedThen = stored
		if e.tries == maxTries {
			q.giveUp([]queued{e}, reason)
			continue
		}
		again = append(again, e)
	}
	return again, reason
}

// withNext puts the next queued event in front of events, if there is one and room for it.
func (q *asyncQueue) withNext(events []queued) []queued {
	if len(events) == groupSize {
		return events
	}
	select {
	case e, open := <-q.ch:
		if open && e.mark == nil {
			return append([]queued{q.taken(e)}, events...)
		}
		if open {
			close(e.mark) // nothing can be sent now, so its caller need not wait
		}
	default:
	}
	return events
}

// giveUp ends events that were taken from the queue and are not stored.
func (q *asyncQueue) giveUp(events []queued, reason error) {
	q.unsettled.Add(-int64(len(events)))
	q.lose(events, reason)
}

// pause waits for d. It returns false at once when Close stops waiting.
func (q *asyncQueue) pause(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-q.ctx.Done():
		return false
	}
}

// logHeld reports, at most once per DropLogInterval, that events wait because the stream stores none.
func (q *asyncQueue) logHeld(reason error) {
	q.logMu.Lock()
	defer q.logMu.Unlock()
	now := time.Now()
	if q.heldSince.IsZero() {
		q.heldSince = now
	}
	if now.Sub(q.lastHeldLog) < q.logInterval() {
		return
	}
	q.lastHeldLog = now
	q.o.logger.Warn("Argus observation stream stores no events; keeping them and trying again",
		zap.Int64("waiting", q.waiting()),
		zap.Int("queue_size", cap(q.ch)),
		zap.Duration("for", now.Sub(q.heldSince)),
		zap.Error(reason))
}

// logStoring reports the end of what logHeld reported.
func (q *asyncQueue) logStoring() {
	q.logMu.Lock()
	defer q.logMu.Unlock()
	if q.heldSince.IsZero() {
		return
	}
	if !q.lastHeldLog.Before(q.heldSince) {
		q.o.logger.Info("Argus observation stream stores events again",
			zap.Duration("after", time.Since(q.heldSince)),
			zap.Int64("waiting", q.waiting()))
	}
	q.heldSince = time.Time{}
}

package observer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	logs "go.uber.org/zap/zaptest/observer"
)

// The tests run on synctest's clock: it stands still while anything has work to do, so times are exact
// and an outage of hours takes none. synctest also fails a test that leaves a goroutine behind.

const (
	groupWait = 10 * time.Millisecond
	// ackTime is how long the fake stream takes to store an event, and answerLimit how long the client
	// waits for an answer that does not come.
	ackTime     = time.Millisecond
	answerLimit = 2500 * time.Millisecond
)

// fakeStream is what the observer publishes to. The test decides what happens to an event.
type fakeStream struct {
	answer func(id string) (after time.Duration, err error)
	// handover is how long the connection takes to accept an event.
	handover time.Duration

	mu        sync.Mutex
	start     time.Time
	sent      []moment
	stored    []moment
	confirmed []string // stored, and the observer has read the answer
	closed    bool
}

// moment is when something happened to an event, from the start of the test.
type moment struct {
	id string
	at time.Duration
}

func (s *fakeStream) PublishAsync(_ context.Context, _, id string, _ []byte) func(context.Context) error {
	time.Sleep(s.handover)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, moment{id, time.Since(s.start)})
	after, err := s.answer(id)
	answered := make(chan struct{})
	time.AfterFunc(after, func() {
		if err == nil {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.stored = append(s.stored, moment{id, time.Since(s.start)})
		}
		close(answered)
	})
	return func(ctx context.Context) error {
		select {
		case <-answered:
		case <-ctx.Done():
			return ctx.Err()
		}
		if err == nil {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.confirmed = append(s.confirmed, id)
		}
		return err
	}
}

func (s *fakeStream) Publish(context.Context, string, string, []byte) error {
	return errors.New("an observer that sends in groups must not wait for each event")
}

func (s *fakeStream) Close() { s.closed = true }

// allSent returns the events handed to the connection so far, in order.
func (s *fakeStream) allSent() []moment {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sent)
}

// allStored returns the events the stream has stored so far, by time.
func (s *fakeStream) allStored() []moment {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.stored)
}

func store() (time.Duration, error)    { return ackTime, nil }
func noAnswer() (time.Duration, error) { return answerLimit, jetstream.ErrAsyncPublishTimeout }
func noRoom() (time.Duration, error) {
	return ackTime, &jetstream.APIError{Code: 503, ErrorCode: 10077, Description: "maximum messages exceeded"}
}

// outage is a stream that answers nothing until end.
func outage(end time.Duration) func(string) (time.Duration, error) {
	start := time.Now()
	return func(string) (time.Duration, error) {
		if time.Since(start) < end {
			return noAnswer()
		}
		return store()
	}
}

func newGrouped(answer func(string) (time.Duration, error), queueSize int) (*fakeStream, *observer) {
	s := &fakeStream{answer: answer, start: time.Now()}
	return s, newTestObserver(s, DefaultOptions().WithAsync(queueSize).WithAsyncGroups(groupWait))
}

func emit(t *testing.T, o *observer, ids ...string) {
	t.Helper()
	for _, id := range ids {
		e := nodeEvent("n")
		e.ID = id
		if err := o.Emit(context.Background(), e); err != nil {
			t.Fatal(err)
		}
	}
}

// ids returns "<prefix>0" to "<prefix><n-1>".
func ids(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprint(prefix, i)
	}
	return out
}

func closeObserver(t *testing.T, o *observer) {
	t.Helper()
	if err := o.Close(context.Background()); err != nil {
		t.Errorf("close: %v", err)
	}
}

func wantSent(t *testing.T, s *fakeStream, want ...moment) {
	t.Helper()
	if got := s.allSent(); !slices.Equal(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
}

// wantStored checks that each of the wanted events is stored once, and nothing else.
func wantStored(t *testing.T, s *fakeStream, want []string) {
	t.Helper()
	var got []string
	for _, m := range s.allStored() {
		got = append(got, m.id)
	}
	slices.Sort(got)
	if want = slices.Sorted(slices.Values(want)); !slices.Equal(got, want) {
		t.Errorf("stored %d events, want %d:\n%v\n%v", len(got), len(want), got, want)
	}
}

func wantStats(t *testing.T, o *observer, want Stats) {
	t.Helper()
	if got := StatsOf(o); got != want {
		t.Errorf("stats %+v, want %+v", got, want)
	}
}

// The first event of a group waits for the others, and they leave in the order they were emitted.
func TestGroupLeavesTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, o := newGrouped(func(string) (time.Duration, error) { return store() }, 100)
		for _, id := range ids("e", 6) { // at 0, 3, 6, 9, 12 and 15 ms
			emit(t, o, id)
			time.Sleep(3 * time.Millisecond)
		}
		time.Sleep(time.Second)
		wantSent(t, s,
			moment{"e0", groupWait}, moment{"e1", groupWait}, moment{"e2", groupWait}, moment{"e3", groupWait},
			moment{"e4", 12*time.Millisecond + groupWait}, moment{"e5", 12*time.Millisecond + groupWait})
		closeObserver(t, o)
		wantStats(t, o, Stats{})
	})
}

// A full group does not wait.
func TestFullGroupLeavesAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, o := newGrouped(func(string) (time.Duration, error) { return store() }, 100)
		all := ids("e", groupSize+1)
		emit(t, o, all...)
		time.Sleep(time.Second)
		var want []moment
		for _, id := range all[:groupSize] {
			want = append(want, moment{id, 0})
		}
		wantSent(t, s, append(want, moment{all[groupSize], groupWait})...)
		closeObserver(t, o)
	})
}

// SendNow's channel closes once the events emitted before it are on their way, without the wait.
func TestSendNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, o := newGrouped(func(string) (time.Duration, error) { return store() }, 100)
		emit(t, o, "e0", "e1")
		time.Sleep(time.Millisecond)
		emit(t, o, "e2")
		<-SendNow(o)
		wantSent(t, s, moment{"e0", time.Millisecond}, moment{"e1", time.Millisecond}, moment{"e2", time.Millisecond})
		<-SendNow(o) // nothing to send
		emit(t, o, "e3")
		time.Sleep(time.Second)
		wantSent(t, s, moment{"e0", time.Millisecond}, moment{"e1", time.Millisecond}, moment{"e2", time.Millisecond},
			moment{"e3", time.Millisecond + groupWait})
		closeObserver(t, o)
		<-SendNow(o)
	})
}

// The channel closes only when the last of the events is on its way, also on a slow connection.
func TestSendNowWaitsForTheHandover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, o := newGrouped(func(string) (time.Duration, error) { return store() }, 200)
		s.handover = time.Millisecond
		emit(t, o, ids("e", groupSize+10)...) // two groups
		<-SendNow(o)
		if n := len(s.allSent()); n != groupSize+10 {
			t.Errorf("%d of %d events were sent when the channel closed", n, groupSize+10)
		}
		closeObserver(t, o)
	})
}

// Without groups there is nothing to wait for, whatever the observer.
func TestSendNowWithoutGroups(t *testing.T) {
	p := &fakePublisher{gate: make(chan struct{})}
	async := newTestObserver(p, DefaultOptions().WithAsync(10))
	emit(t, async, "e0")
	for name, obs := range map[string]Observer{
		"async":   async,
		"sync":    newTestObserver(p, DefaultOptions()),
		"foreign": struct{ Observer }{async},
		"nil":     nil,
	} {
		select {
		case <-SendNow(obs):
		default:
			t.Errorf("%s: the channel is not closed", name)
		}
	}
	close(p.gate)
	closeObserver(t, async)
}

// An answer that never came, as when the stream's leader moves, costs a short wait and nothing else.
func TestUnansweredGroupIsSentAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		warnings, logger := recordLogs()
		s, o := newGrouped(outage(time.Second), 100)
		o.logger = logger
		emit(t, o, ids("e", 5)...)
		time.Sleep(10 * time.Second)
		wantStored(t, s, ids("e", 5))
		if stored := s.allStored(); stored[len(stored)-1].at > answerLimit+time.Second {
			t.Errorf("the last event was stored after %v", stored[len(stored)-1].at)
		}
		if n := warnings.Len(); n != 0 {
			t.Errorf("%d log lines for a short interruption", n)
		}
		closeObserver(t, o)
		wantStats(t, o, Stats{})
	})
}

// While the stream stores nothing, no event is given up however long it takes, only a few are sent, and
// it is reported now and then.
func TestOutageLosesNoEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const down = 3 * time.Hour // long enough to try every event several times
		lines, logger := recordLogs()
		s, o := newGrouped(outage(down), 1000)
		o.logger = logger
		all := ids("e", 1000)
		for _, id := range all {
			emit(t, o, id)
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(down - 10*time.Second)
		// The groups that were under way, then one event per worker about every three seconds.
		if n := len(s.allSent()); n > 4*groupSize+4*int(down/(3*time.Second)) {
			t.Errorf("%d events were sent during the outage", n)
		}
		time.Sleep(20 * time.Second)
		wantStored(t, s, all)
		closeObserver(t, o)
		wantStats(t, o, Stats{})

		held, again := lines.FilterMessageSnippet("stores no events"), lines.FilterMessageSnippet("stores events again")
		if n, most := held.Len(), int(down/(30*time.Second)); n < most*3/4 || n > most {
			t.Errorf("%d warnings, want about %d, one per half minute", n, most)
		}
		if n := again.Len(); n != 1 {
			t.Fatalf("%d lines say that the stream stores events again, want one", n)
		}
		if after := again.All()[0].ContextMap()["after"].(time.Duration); after < down-10*time.Second || after > down+10*time.Second {
			t.Errorf("the outage is reported as %v, want about %v", after, down)
		}
	})
}

// During an outage the queue fills, and then the newest events are dropped.
func TestOutageFillsTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, o := newGrouped(outage(time.Minute), 100)
		kept, dropped := ids("e", 4*groupSize+100), ids("late", 50)
		for group := range slices.Chunk(kept, groupSize) {
			emit(t, o, group...)
			synctest.Wait() // a worker takes them, until each has a group
		}
		emit(t, o, dropped...)
		wantStats(t, o, Stats{Dropped: 50})
		time.Sleep(2 * time.Minute)
		wantStored(t, s, kept)
		closeObserver(t, o)
		wantStats(t, o, Stats{Dropped: 50})
	})
}

// An event the stream never answers, while it stores others, is given up and delays none of them.
func TestEventThatKeepsFailingIsGivenUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, o := newGrouped(func(id string) (time.Duration, error) {
			if id == "bad" {
				return noAnswer()
			}
			return store()
		}, 100)
		emit(t, o, "bad")
		others := ids("e", 300)
		for i, id := range others {
			emit(t, o, id)
			time.Sleep(100 * time.Millisecond)
			if len(s.allStored()) != i+1 {
				t.Errorf("%s was not stored after 100 ms", id)
			}
		}
		if n := countSent(s, "bad"); n != maxTries {
			t.Errorf("the failing event was sent %d times, want %d", n, maxTries)
		}
		closeObserver(t, o)
		wantStats(t, o, Stats{Failed: 1})
	})
}

// Events the stream never answers do not stop the others, even when there are more of them than workers
// to wait for them and nothing else is being stored.
func TestFailingEventsDoNotStopTheOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, o := newGrouped(func(id string) (time.Duration, error) {
			if id[0] == 'b' {
				return noAnswer()
			}
			return store()
		}, 1000)
		for _, id := range ids("bad", 12) {
			emit(t, o, id)
			time.Sleep(2 * groupWait) // each is a group of its own
		}
		emitted := map[string]time.Duration{}
		for _, id := range ids("e", 180) {
			emit(t, o, id)
			emitted[id] = time.Since(s.start)
			time.Sleep(time.Second)
		}
		var worst, late time.Duration
		for _, m := range s.allStored() {
			delay := m.at - emitted[m.id]
			worst = max(worst, delay)
			if emitted[m.id] > time.Minute {
				late = max(late, delay)
			}
		}
		wantStored(t, s, ids("e", 180))
		if worst > 15*time.Second || late > 2*groupWait {
			t.Errorf("events were stored after up to %v, and %v once a minute had passed", worst, late)
		}
		closeObserver(t, o)
		wantStats(t, o, Stats{Failed: 12})
	})
}

// An event the server refuses for good is counted, and not sent again.
func TestRefusedEventIsNotSentAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, o := newGrouped(func(id string) (time.Duration, error) {
			if id == "e1" {
				return ackTime, &jetstream.APIError{Code: 400, Description: "refused"}
			}
			return store()
		}, 100)
		emit(t, o, "e0", "e1", "e2")
		time.Sleep(time.Minute)
		if n := countSent(s, "e1"); n != 1 {
			t.Errorf("the refused event was sent %d times", n)
		}
		wantStored(t, s, []string{"e0", "e2"})
		closeObserver(t, o)
		wantStats(t, o, Stats{Failed: 1})
	})
}

// A full stream refuses events for now: they wait for room.
func TestFullStreamKeepsEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		s, o := newGrouped(func(string) (time.Duration, error) {
			if time.Since(start) < time.Hour {
				return noRoom()
			}
			return store()
		}, 100)
		emit(t, o, ids("e", 20)...)
		time.Sleep(time.Hour + time.Minute)
		wantStored(t, s, ids("e", 20))
		closeObserver(t, o)
		wantStats(t, o, Stats{})
	})
}

// A stream at its limit takes an event when its consumer has made room for one, and refuses the others
// meanwhile. None of them is given up for that.
func TestStreamAtItsLimitKeepsEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start, taken := time.Now(), 0
		s, o := newGrouped(func(string) (time.Duration, error) {
			if room := int(time.Since(start) / (100 * time.Millisecond)); taken < room {
				taken++
				return store()
			}
			return noRoom()
		}, 1000)
		all := ids("e", 600)
		emit(t, o, all...)
		time.Sleep(2 * time.Minute)
		wantStored(t, s, all)
		closeObserver(t, o)
		wantStats(t, o, Stats{})
	})
}

// Close sends what is queued without the wait, and returns when it is stored.
func TestCloseSendsTheLastGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, o := newGrouped(func(string) (time.Duration, error) { return store() }, 1000)
		emit(t, o, ids("e", 500)...)
		closeObserver(t, o)
		if took := time.Since(s.start); took > 10*ackTime {
			t.Errorf("close took %v", took)
		}
		wantStored(t, s, ids("e", 500))
		if !s.closed {
			t.Error("the publisher was not closed")
		}
		wantStats(t, o, Stats{})
	})
}

// Close during an outage returns at its deadline and gives up what is left.
func TestCloseDuringAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, o := newGrouped(outage(time.Hour), 1000)
		emit(t, o, ids("e", 700)...)
		mark := SendNow(o)
		time.Sleep(20 * time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := o.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("close: %v", err)
		}
		if took := time.Since(s.start); took != 23*time.Second {
			t.Errorf("close returned after %v, want its deadline at 23s", took)
		}
		sent := len(s.allSent())
		synctest.Wait()
		wantStats(t, o, Stats{Failed: 700})
		<-mark
		time.Sleep(time.Minute)
		if len(s.allSent()) != sent {
			t.Error("events were sent after Close")
		}
		if !s.closed {
			t.Error("the publisher was not closed")
		}
	})
}

// Whatever the stream does, each event ends up stored or counted, and is not sent again once stored.
func TestEveryEventIsAccountedFor(t *testing.T) {
	for seed := range uint64(40) {
		synctest.Test(t, func(t *testing.T) {
			stream, emitter := rand.New(rand.NewPCG(seed, 0)), rand.New(rand.NewPCG(seed, 1))
			const down, full = 1, 2
			state := 0 // changes now and then
			s, o := newGrouped(func(id string) (time.Duration, error) {
				if stream.IntN(100) == 0 {
					state = stream.IntN(3)
				}
				after := time.Duration(stream.IntN(50)) * time.Millisecond
				switch n := stream.IntN(100); {
				case state == down && n < 50:
					return noAnswer()
				case state == down:
					return after, jetstream.ErrNoStreamResponse
				case state == full && n < 90:
					return noRoom()
				case n < 2:
					return noAnswer()
				case n < 4:
					return after, &jetstream.APIError{Code: 400}
				case n < 6:
					return after, &jetstream.APIError{Code: 429}
				}
				return after, nil
			}, 200)
			all := ids("e", 2000)
			for _, id := range all {
				emit(t, o, id)
				switch emitter.IntN(20) {
				case 0:
					SendNow(o)
				case 1:
					time.Sleep(time.Duration(emitter.IntN(300)) * time.Millisecond)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(emitter.IntN(20))*time.Second)
			defer cancel()
			_ = o.Close(ctx)
			synctest.Wait()

			slices.Sort(s.confirmed)
			if n := len(slices.Compact(slices.Clone(s.confirmed))); n != len(s.confirmed) {
				t.Errorf("seed %d: %d events were sent again after they were stored", seed, len(s.confirmed)-n)
			}
			st := StatsOf(o)
			if n := len(s.confirmed) + int(st.Dropped+st.Failed); n != len(all) || o.async.waiting() != 0 {
				t.Errorf("seed %d: %d stored, %+v and %d waiting of %d events", seed, len(s.confirmed), st, o.async.waiting(), len(all))
			}
		})
	}
}

func countSent(s *fakeStream, id string) (n int) {
	for _, m := range s.allSent() {
		if m.id == id {
			n++
		}
	}
	return n
}

func recordLogs() (*logs.ObservedLogs, *zap.Logger) {
	core, recorded := logs.New(zapcore.InfoLevel)
	return recorded, zap.New(core)
}

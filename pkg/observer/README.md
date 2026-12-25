# pkg/observer

Synchronous, thread-safe wrapper over NATS JetStream for emitting Argus observation events.

## Purpose

`observer` turns a NATS JetStream handle into a safe, reusable interface for emitting
[Argus events](../event/README.md). By default every `Emit` call publishes synchronously and
returns the actual delivery result, so callers know immediately whether the event reached the
broker. In async mode (`WithAsync`) `Emit` queues the event and returns at once, so a slow
OBSERVATION stream never slows the caller. `WithAsyncGroups` sends the queued events in
[groups](#sending-events-in-groups), which costs the NATS servers less.

## Quick start

```go
import (
    "context"
    "github.com/nats-io/nats.go"
    "github.com/nats-io/nats.go/jetstream"
    "github.com/wehubfusion/Argus/pkg/observer"
    "go.uber.org/zap"
)

nc, _ := nats.Connect("nats://localhost:4222")
js, _ := jetstream.New(nc)
logger, _ := zap.NewProduction()

obs, err := observer.NewObserver(js, observer.DefaultOptions(), logger)
if err != nil {
    // handle startup failure
}
defer obs.Close(context.Background())
```

## Observer interface

```go
type Observer interface {
    Emit(ctx context.Context, evt *event.Event) error
    Close(ctx context.Context) error
}
```

### `Emit(ctx, evt)`

Validates the event, serializes it to JSON, and publishes it to the NATS subject that
corresponds to `evt.Type` (via `event.SubjectForEventType`). Returns synchronously with the
delivery result.

Auto-populates `Timestamp` and `Version` if absent. The publish id (`Nats-Msg-Id`) is
`evt.EmitID()`: `evt.DedupID()`, a hash of the type, tenant, workflow, run, node and data, unless
the caller set `ID` itself (the ID `event.New` generates does not count). Publishing the same event
twice is therefore stored once, while a retried unit's `node.ended` with a different outcome is a
different event (`pkg/event/event.go`).

In async mode `Emit` returns `nil` once the event is validated, serialised and queued. A full queue
drops the event; drops and publish failures are counted (`observer.StatsOf`) and logged as
`Argus observation events lost` at most once per `DropLogInterval` (`pkg/observer/async.go`).

Error return values:

| Error | Meaning |
|---|---|
| `nil` | Event delivered to the broker |
| `ErrObserverClosed` | `Close()` was called before this `Emit` |
| wrapped error | Validation, serialization, or NATS publish failure |

(`pkg/observer/observer.go:88`)

### `Close(ctx)`

Marks the observer as closed. Subsequent `Emit` calls return `ErrObserverClosed`. In async mode it
then waits for queued events to be published, until `ctx` ends or, when `ctx` has no deadline,
`CloseFlushTimeout`, and returns the context error if events were left. Safe to call multiple
times — idempotent via `sync.Once`. Close the observer before its NATS connection.

## Sending events in groups

A stream with replicas exchanges messages between its servers for every event it stores by itself.
For small events that is most of the work, and it is hardly more for several events that arrive
together. With `WithAsyncGroups` the first event of a group waits a few milliseconds for others, and up
to 64 events are sent together, in the order they were emitted:

```go
opts := observer.DefaultOptions().
    WithAsync(10_000).
    WithAsyncGroups(10 * time.Millisecond)
```

| | One by one (default) | In groups |
|---|---|---|
| When an event is stored | At once | Up to the wait later |
| Order | Events can overtake each other | Kept, but for events that are sent again |
| The server does not answer | Sent once more, then counted as failed | Sent again until it is stored. While the stream stores nothing none is given up: events wait, and one that finds the queue full is dropped |
| The stream is full, or the server busy | Counted as failed | Sent again until there is room, in the same way |
| An event gets no answer while others are stored | Counted as failed | Counted as failed after three tries |
| The server refuses an event for good | Counted as failed | Counted as failed |
| The process is killed | Queued events are lost | The same, and the events of the last group |

While the stream stores nothing, the observer keeps trying with single events, so an outage costs
little. It logs `Argus observation stream stores no events; keeping them and trying again` at most once
per `DropLogInterval`, and `Argus observation stream stores events again` when it is over
(`pkg/observer/groups.go`).

### `SendNow(obs)`

Sends the events emitted so far without waiting for others to join them, and returns a channel that
closes once they are handed to the NATS connection. Use it before you publish something that must not
overtake them: what you publish on the same connection afterwards reaches the server after them. Set a
limit of your own, because events wait while the stream stores nothing.

```go
select {
case <-observer.SendNow(obs):
case <-time.After(250 * time.Millisecond):
}
```

To make events leave early, call it and ignore the channel. It does nothing on an observer that does
not send in groups: the channel is closed from the start.

## `NewObserver`

```go
func NewObserver(js jetstream.JetStream, opts Options, logger *zap.Logger) (Observer, error)
```

Creates the observer and the underlying NATS stream (create-or-update semantics). Fails if
`js` is nil. `js` comes from the `github.com/nats-io/nats.go/jetstream` package
(`jetstream.New(nc)`); the legacy `nats.JetStreamContext` is not accepted. Uses `zap.NewProduction()` if `logger` is nil.

**Nil-safe pattern:** when observation is disabled, pass `nil` for the observer and guard
every call site:

```go
if obs != nil {
    obs.Emit(ctx, evt)
}
```

## Options

All fields have defaults; call `DefaultOptions()` to start.

| Field | Default | Description |
|---|---|---|
| `StreamName` | `"OBSERVATION"` | JetStream stream that receives all observation events |
| `StreamMaxAge` | 30 days | How long the stream keeps an event nobody has handled |
| `StreamMaxMsgs` | 3 000 000 | Maximum events stored in the stream. An existing stream is brought to it at start |
| `StreamMaxBytes` | 4 GiB | Maximum size of the stream on disk. An existing stream is brought to it at start |
| `PublishTimeout` | 5 s | Time an event has to be stored. If the server has not answered after half of it, the event is sent once more under the same message ID. In groups it is only the wait for an answer: half of it for each try |
| `AsyncQueueSize` | 0 (sync) | Above 0, async mode with a queue of this many events (`WithAsync`) |
| `AsyncWorkers` | 4 | Goroutines publishing queued events. Events can reach the stream out of order. In groups: how many groups can wait for their answers at once |
| `AsyncGroupWait` | 0 (off) | In async mode, how long the first event of a group waits for others (`WithAsyncGroups`). See [Sending events in groups](#sending-events-in-groups) |
| `DropLogInterval` | 30 s | Least time between two "events lost" log lines |
| `CloseFlushTimeout` | 5 s | How long `Close` waits for the queue when `ctx` has no deadline |

(`pkg/observer/options.go`)

The observer creates a missing stream as a **work queue**: an event leaves it once its consumer
acknowledges it, and a full stream refuses new events, so `Emit` returns an error (in async mode the
event is counted as failed). A stream that already exists keeps its retention. One on limits
retention keeps handled events too and, when full, drops its oldest. See
[NATS contract](../../README.md#nats-contract) for what a work queue asks of its consumer.

Fluent builder:

```go
opts := observer.DefaultOptions().
    WithStreamName("MY_STREAM").
    WithStreamMaxAge(7 * 24 * time.Hour).
    WithPublishTimeout(10 * time.Second)
```

## Thread safety

`Observer` is safe for concurrent use from multiple goroutines. The `isClosed` flag is
guarded by a `sync.RWMutex`; the `closeOnce` ensures the close action runs exactly once.
(`pkg/observer/observer.go:32-39`)

## Observability

Every successful publish logs at INFO:

```
Argus observation event published
  event_type=<type>  workflow_id=<id>  run_id=<id>  node_id=<id>  dedupe_msg_id=<id>
```

Use `dedupe_msg_id` to correlate emission order with Athena consumption and detect races.

## Error sentinel

```go
var ErrObserverClosed = errors.New("observer is closed")
```

(`pkg/observer/errors.go`)

## See also

- [pkg/event](../event/README.md) — event types, payload structs, NATS subjects
- [pkg/emitter](../emitter/README.md) — payload size threshold and blob upload helpers
- [Argus README](../../README.md) — quick-start and architecture overview

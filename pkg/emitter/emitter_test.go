package emitter

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/wehubfusion/Argus/pkg/event"
)

// A node with empty input still sends node.started, with an empty payload and no document written,
// so Athena records its start time (workplans/segments-and-arrays phase 7 step 9).
func TestNodeStartWithEmptyInputIsSent(t *testing.T) {
	for _, withLane := range []bool{false, true} {
		obs := &captureObserver{}
		w := &fakeWriter{}
		em := NewArgusNodeStartEmitter(obs, w, nil)
		ctx := context.Background()
		var lane *Lane
		if withLane {
			lane = NewLane(LaneOptions{}, nil)
			ctx = WithLane(ctx, lane)
		}
		if err := em.EmitNodeStart(ctx, NodeStartEmitParams{ClientID: "c", WorkflowID: "w", RunID: "r", NodeID: "n"}); err != nil {
			t.Fatal(err)
		}
		if lane != nil {
			if err := lane.Drain(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		if len(obs.events) != 1 || obs.events[0].Type != event.TypeNodeStarted {
			t.Fatalf("lane %v: events %+v", withLane, obs.events)
		}
		var start event.StartNode
		if err := json.Unmarshal(obs.events[0].Data, &start); err != nil {
			t.Fatal(err)
		}
		if start.StartedAt == 0 || (start.Input != nil && (start.Input.Document != nil || len(start.Input.Files) != 0)) {
			t.Fatalf("lane %v: want a start time and no input document: %+v", withLane, start)
		}
		if len(w.targets) != 0 {
			t.Fatalf("lane %v: a document was written for empty input: %v", withLane, w.targets)
		}
	}
}

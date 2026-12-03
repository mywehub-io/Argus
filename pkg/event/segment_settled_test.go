package event

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSegmentSettledIsARunLevelEvent(t *testing.T) {
	e := New(TypeSegmentSettled).WithClient("c").WithWorkflow("w").WithRun("r").
		WithData(SegmentSettled{SegmentID: "s", ExecutionID: "x", Attempt: 1, PlanHash: "sha256:1",
			Rows: []SettledRow{{NodeID: "n", Status: "failed", Attempt: 1, ErrorCode: "SEGMENT_GIVEN_UP",
				Events: []SettledEvent{{Port: "/error", Fired: true}}}}})
	if err := e.Validate(); err != nil {
		t.Fatalf("valid segment.settled refused: %v", err)
	}
	if err := New(TypeSegmentSettled).WithClient("c").WithWorkflow("w").Validate(); err != ErrMissingRunID {
		t.Fatalf("missing run: %v", err)
	}
	if got := SubjectForEventType(TypeSegmentSettled); got != "OBSERVE.WORKFLOW.SEGMENT.SETTLED" {
		t.Fatalf("subject %q", got)
	}
	if got := SubjectForEventTypeWithEnv(TypeSegmentSettled, "env1"); got != "OBSERVE.WORKFLOW.SEGMENT.SETTLED.env1" {
		t.Fatalf("subject with env %q", got)
	}
	// The row's JSON names are contract §3.3's (Icarus NodeStatusRow).
	b, _ := json.Marshal(e.Data)
	for _, key := range []string{`"segmentId"`, `"executionId"`, `"planHash"`, `"rows"`, `"nodeId"`, `"status"`,
		`"attempt"`, `"errorCode"`, `"events"`, `"port"`, `"fired"`} {
		if !strings.Contains(string(b), key) {
			t.Fatalf("%s missing from %s", key, b)
		}
	}
}

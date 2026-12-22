package event

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
)

// The id is the hash of the NUL-ended fields and the data: consumers and retries rely on it.
func TestDedupIDIsStable(t *testing.T) {
	for _, long := range []int{0, 1, 36, 500} {
		p := strings.Repeat("x", long)
		e := &Event{Type: TypeNodeEnded, EnvironmentID: p, ClientID: "c" + p, WorkflowID: "w" + p, RunID: "r" + p, NodeID: "n", Data: []byte(`{"a":1}`)}
		sum := sha256.Sum256([]byte(strings.Join([]string{e.Type, e.EnvironmentID, e.ClientID, e.WorkflowID, e.RunID, e.NodeID}, "\x00") + "\x00" + string(e.Data)))
		if got, want := e.DedupID(), hex.EncodeToString(sum[:])[:32]; got != want {
			t.Fatalf("len %d: %s, want %s", long, got, want)
		}
	}
}

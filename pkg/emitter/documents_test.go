package emitter

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/wehubfusion/Argus/pkg/event"
)

type captureObserver struct{ events []*event.Event }

func (c *captureObserver) Emit(_ context.Context, e *event.Event) error {
	c.events = append(c.events, e)
	return nil
}
func (c *captureObserver) Close(context.Context) error { return nil }

type fakeWriter struct {
	err     error
	targets []DocumentTarget
	data    [][]byte
}

func (f *fakeWriter) WriteDocument(_ context.Context, t DocumentTarget, data []byte) (event.FileRef, error) {
	if f.err != nil {
		return event.FileRef{}, f.err
	}
	f.targets = append(f.targets, t)
	f.data = append(f.data, data)
	return event.FileRef{Path: "results/w/r/" + t.NodeID + "/" + t.Direction + ".json", Size: int64(len(data)), ContentType: "application/json"}, nil
}

const fileOut = `{"rows":2,"encoded":{"$file":{"path":"results/w/r/n/encoded.csv","size":10,"contentType":"text/csv"}},` +
	`"files":[{"$file":{"path":"results/w/r/n/a.txt","size":3},"key":"a"}]}`

func TestNodeEndSendsTheDocument(t *testing.T) {
	obs := &captureObserver{}
	w := &fakeWriter{}
	em := NewArgusNodeEndEmitter(obs, w, nil)
	var out interface{}
	_ = json.Unmarshal([]byte(fileOut), &out)
	if err := em.EmitNodeEnd(context.Background(), NodeEndEmitParams{ClientID: "c", WorkflowID: "w", RunID: "r", NodeID: "n", Output: out}); err != nil {
		t.Fatal(err)
	}
	var end event.EndNode
	if err := json.Unmarshal(obs.events[0].Data, &end); err != nil {
		t.Fatal(err)
	}
	p := end.Output
	if p == nil || p.Document == nil || p.Document.Path != "results/w/r/n/output.json" {
		t.Fatalf("want only a document reference: %+v", p)
	}
	if len(p.Files) != 2 {
		t.Fatalf("want 2 files, got %+v", p.Files)
	}
	keys := map[string]string{}
	for _, f := range p.Files {
		keys[f.Key] = f.File.Path
		if f.Direction != DirectionOutput {
			t.Fatalf("direction %q", f.Direction)
		}
	}
	if keys["/encoded"] != "results/w/r/n/encoded.csv" || keys["/files/0"] != "results/w/r/n/a.txt" {
		t.Fatalf("file keys wrong: %v", keys)
	}
}

func TestNodeStartSendsTheDocument(t *testing.T) {
	obs := &captureObserver{}
	w := &fakeWriter{}
	em := NewArgusNodeStartEmitter(obs, w, nil)
	in := []byte(`{"data":{"$file":{"path":"results/w/r/trigger/payload.csv","size":5}}}`)
	if err := em.EmitNodeStart(context.Background(), NodeStartEmitParams{ClientID: "c", WorkflowID: "w", RunID: "r", NodeID: "n", Input: in}); err != nil {
		t.Fatal(err)
	}
	var start event.StartNode
	_ = json.Unmarshal(obs.events[0].Data, &start)
	if start.Input == nil || start.Input.Document == nil || w.targets[0].Direction != DirectionInput || string(w.data[0]) != string(in) {
		t.Fatalf("input document not written and sent: %+v", start.Input)
	}
	if len(start.Input.Files) != 1 || start.Input.Files[0].Key != "/data" {
		t.Fatalf("input files: %+v", start.Input.Files)
	}
}

// A failed write still sends the event, with no document: the node's start is not lost.
func TestDocumentWriteFailureStillSendsTheEvent(t *testing.T) {
	obs := &captureObserver{}
	em := NewArgusNodeStartEmitter(obs, &fakeWriter{err: errors.New("store down")}, nil)
	in := []byte(`{"data":{"$file":{"path":"results/w/r/trigger/payload.csv","size":5}}}`)
	if err := em.EmitNodeStart(context.Background(), NodeStartEmitParams{ClientID: "c", WorkflowID: "w", RunID: "r", NodeID: "n", Input: in}); err != nil {
		t.Fatal(err)
	}
	var start event.StartNode
	_ = json.Unmarshal(obs.events[0].Data, &start)
	if len(obs.events) != 1 || start.Input == nil || start.Input.Document != nil || len(start.Input.Files) != 0 {
		t.Fatalf("want the event with an empty input payload: %+v", start.Input)
	}
}

func TestScanFilesIgnoresDataThatIsNotARef(t *testing.T) {
	if got := ScanFiles([]byte(`{"$file":"not an object","x":{"$file":{"size":3}}}`), DirectionInput); len(got) != 0 {
		t.Fatalf("want none, got %+v", got)
	}
	if got := ScanFiles([]byte(`not json`), DirectionInput); got != nil {
		t.Fatal("non-JSON has no files")
	}
}

// A loop node's node.ended carries its item counts on the event;
// any other node's leaves them out.
func TestNodeEndCarriesLoopItemCounts(t *testing.T) {
	obs := &captureObserver{}
	em := NewArgusNodeEndEmitter(obs, &fakeWriter{}, nil)
	p := NodeEndEmitParams{ClientID: "c", WorkflowID: "w", RunID: "r", NodeID: "n", Output: map[string]interface{}{},
		ItemsIn: 4, ItemsOut: 3, ItemsFiltered: 1}
	if err := em.EmitNodeEnd(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	p.ItemsIn, p.ItemsOut, p.ItemsFiltered = 0, 0, 0
	if err := em.EmitNodeEnd(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	var end event.EndNode
	if err := json.Unmarshal(obs.events[0].Data, &end); err != nil {
		t.Fatal(err)
	}
	if end.ItemsIn != 4 || end.ItemsOut != 3 || end.ItemsFiltered != 1 {
		t.Fatalf("counts %+v", end)
	}
	var plain map[string]interface{}
	if err := json.Unmarshal(obs.events[1].Data, &plain); err != nil {
		t.Fatal(err)
	}
	if _, ok := plain["itemsIn"]; ok {
		t.Fatalf("a node outside a loop carries counts: %v", plain)
	}
}

// OutputJSON is written as it is, in place of Output, and the event is the same.
func TestNodeEndTakesEncodedOutput(t *testing.T) {
	obs := &captureObserver{}
	w := &fakeWriter{}
	em := NewArgusNodeEndEmitter(obs, w, nil)
	p := NodeEndEmitParams{ClientID: "c", WorkflowID: "w", RunID: "r", NodeID: "n", Output: json.RawMessage(fileOut)}
	if err := em.EmitNodeEnd(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	p.Output, p.OutputJSON = "ignored", []byte(fileOut)
	if err := em.EmitNodeEnd(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if string(w.data[0]) != string(w.data[1]) {
		t.Fatalf("documents differ:\n%s\n%s", w.data[0], w.data[1])
	}
	var a, b event.EndNode
	_ = json.Unmarshal(obs.events[0].Data, &a)
	_ = json.Unmarshal(obs.events[1].Data, &b)
	if len(a.Output.Files) != 2 || !sameFiles(a.Output.Files, b.Output.Files) {
		t.Fatalf("files differ: %+v %+v", a.Output, b.Output)
	}
}

// The lane copies an input the caller may reuse, and keeps one it was given.
func TestLaneCopiesOnlyAnInputItWasNotGiven(t *testing.T) {
	for _, keep := range []bool{false, true} {
		w := &fakeWriter{}
		em := NewArgusNodeStartEmitter(&captureObserver{}, w, nil)
		lane := NewLane(LaneOptions{}, nil)
		in := []byte(`{"a":1}`)
		if err := em.EmitNodeStart(WithLane(context.Background(), lane), NodeStartEmitParams{ClientID: "c", WorkflowID: "w", RunID: "r", NodeID: "n", Input: in, KeepInput: keep}); err != nil {
			t.Fatal(err)
		}
		if err := lane.Drain(context.Background()); err != nil {
			t.Fatal(err)
		}
		if shared := &w.data[0][0] == &in[0]; shared != keep {
			t.Fatalf("KeepInput %v: shared %v", keep, shared)
		}
	}
}

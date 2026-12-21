package emitter

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/wehubfusion/Argus/pkg/event"
)

// benchObserver does what the real observer does up to the publish.
type benchObserver struct{ n int }

func (o *benchObserver) Emit(_ context.Context, e *event.Event) error {
	e.ID = e.EmitID()
	b, err := e.Bytes()
	o.n += len(b)
	return err
}
func (o *benchObserver) Close(context.Context) error { return nil }

type benchWriter struct{}

func (benchWriter) WriteDocument(_ context.Context, t DocumentTarget, data []byte) (event.FileRef, error) {
	return event.FileRef{Path: "results/w/r/" + t.NodeID + "." + t.Direction + ".json", Size: int64(len(data)), ContentType: "application/json", FileName: t.NodeID + "." + t.Direction + ".json"}, nil
}

func benchDoc(rows int, withFile bool) map[string]interface{} {
	list := make([]interface{}, rows)
	for i := range list {
		list[i] = map[string]interface{}{"id": float64(i), "name": fmt.Sprintf("Synthetic Person %d", i), "active": i%2 == 0,
			"address": map[string]interface{}{"line1": "1 Example <Street>", "postcode": "ZZ1 1ZZ"}, "score": 12.5}
	}
	doc := map[string]interface{}{"rows": list, "count": float64(rows)}
	if withFile {
		doc["file"] = map[string]interface{}{"$file": map[string]interface{}{"path": "results/w/r/n/a.csv", "size": float64(10)}}
	}
	return doc
}

func BenchmarkScanFiles(b *testing.B) {
	for _, rows := range []int{1, 1000} {
		for _, withFile := range []bool{false, true} {
			data, _ := json.Marshal(benchDoc(rows, withFile))
			b.Run(fmt.Sprintf("rows=%d/file=%v", rows, withFile), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(data)))
				for i := 0; i < b.N; i++ {
					ScanFiles(data, DirectionInput)
				}
			})
		}
	}
}

func BenchmarkEmitNode(b *testing.B) {
	for _, rows := range []int{1, 1000} {
		for _, lane := range []bool{false, true} {
			b.Run(fmt.Sprintf("rows=%d/lane=%v", rows, lane), func(b *testing.B) {
				doc := benchDoc(rows, false)
				input, _ := json.Marshal(doc)
				obs := &benchObserver{}
				start, end := NewArgusNodeStartEmitter(obs, benchWriter{}, nil), NewArgusNodeEndEmitter(obs, benchWriter{}, nil)
				ctx := context.Background()
				var l *Lane
				if lane {
					l = NewLane(LaneOptions{}, nil)
					ctx = WithLane(ctx, l)
				}
				node := strings.Repeat("n", 36)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_ = start.EmitNodeStart(ctx, NodeStartEmitParams{ClientID: "c", ProjectID: "p", WorkflowID: "w", RunID: "r", NodeID: node, Label: "Map rows", Input: input})
					_ = end.EmitNodeEnd(ctx, NodeEndEmitParams{ClientID: "c", ProjectID: "p", WorkflowID: "w", RunID: "r", NodeID: node, Label: "Map rows", Output: doc})
					if l != nil {
						_ = l.Flush(ctx, "r")
					}
				}
			})
		}
	}
}

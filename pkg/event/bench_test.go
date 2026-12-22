package event

import (
	"strings"
	"testing"
)

func benchEnd() *EndNode {
	id := strings.Repeat("a", 36)
	return &EndNode{WorkflowID: id, RunID: id, ClientID: id, ProjectID: id, NodeID: id, Label: "Map rows", EndedAt: 1765000000000,
		Output: &Payload{Document: &FileRef{Path: "results/" + id + "/" + id + "/" + id + ".output.json", Size: 1024, ContentType: "application/json", FileName: id + ".output.json"}}}
}

func newBenchEvent(d any) *Event {
	id := strings.Repeat("a", 36)
	return New(TypeNodeEnded).WithClient(id).WithWorkflow(id).WithRun(id).WithNode(id).WithEnvironment(id).WithData(d)
}

func BenchmarkBuild(b *testing.B) {
	d := benchEnd()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		newBenchEvent(d)
	}
}

func BenchmarkDedupID(b *testing.B) {
	e := newBenchEvent(benchEnd())
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		e.DedupID()
	}
}

func BenchmarkBytes(b *testing.B) {
	e := newBenchEvent(benchEnd())
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = e.Bytes()
	}
}

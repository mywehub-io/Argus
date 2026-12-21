package nats

import (
	"context"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
)

type benchJS struct{}

func (benchJS) Stream(context.Context, string) (jetstream.Stream, error) {
	return nil, jetstream.ErrStreamNotFound
}
func (benchJS) CreateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	return nil, nil
}
func (benchJS) UpdateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	return nil, nil
}
func (benchJS) PublishMsg(context.Context, *nats.Msg, ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	return &jetstream.PubAck{Stream: "OBSERVATION", Sequence: 1}, nil
}

func BenchmarkPublish(b *testing.B) {
	p, err := NewPublisher(benchJS{}, PublisherConfig{StreamName: "OBSERVATION", PublishTimeout: 5e9}, zap.NewNop())
	if err != nil {
		b.Fatal(err)
	}
	data := make([]byte, 700)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := p.Publish(context.Background(), "OBSERVE.WORKFLOW.NODE.ENDED", "0123456789abcdef0123456789abcdef", data); err != nil {
			b.Fatal(err)
		}
	}
}

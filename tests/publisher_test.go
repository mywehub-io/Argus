package tests

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/wehubfusion/Argus/internal/nats"
	"go.uber.org/zap"
)

func TestNewPublisher_Success(t *testing.T) {
	mockJS := NewMockJetStream()
	logger := zap.NewNop()

	config := nats.PublisherConfig{
		StreamName:     "TEST_STREAM",
		StreamMaxAge:   24 * time.Hour,
		StreamMaxMsgs:  1000,
		PublishTimeout: 5 * time.Second,
	}

	pub, err := nats.NewPublisher(mockJS, config, logger)
	if err != nil {
		t.Fatalf("Expected no error, got: %v", err)
	}
	if pub == nil {
		t.Fatal("Expected publisher to be created")
	}

	// Verify stream was created
	streams := mockJS.GetStreams()
	if _, exists := streams["TEST_STREAM"]; !exists {
		t.Error("Expected stream to be created")
	}
}

func TestNewPublisher_NilJetStream(t *testing.T) {
	logger := zap.NewNop()

	config := nats.PublisherConfig{
		StreamName:     "TEST_STREAM",
		StreamMaxAge:   24 * time.Hour,
		StreamMaxMsgs:  1000,
		PublishTimeout: 5 * time.Second,
	}

	pub, err := nats.NewPublisher(nil, config, logger)
	if err == nil {
		t.Fatal("Expected error for nil JetStream context")
	}
	if pub != nil {
		t.Fatal("Expected publisher to be nil")
	}
}

func TestNewPublisher_StreamAlreadyExists(t *testing.T) {
	mockJS := NewMockJetStream()
	logger := zap.NewNop()

	// Create stream first
	streamConfig := jetstream.StreamConfig{
		Name:     "EXISTING_STREAM",
		Subjects: []string{"OBSERVE.>"},
		Storage:  jetstream.FileStorage,
		MaxAge:   24 * time.Hour,
		MaxMsgs:  1000,
		Replicas: 1,
	}
	_, err := mockJS.AddStream(streamConfig)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}

	// Create publisher with same stream name
	config := nats.PublisherConfig{
		StreamName:     "EXISTING_STREAM",
		StreamMaxAge:   24 * time.Hour,
		StreamMaxMsgs:  1000,
		PublishTimeout: 5 * time.Second,
	}

	pub, err := nats.NewPublisher(mockJS, config, logger)
	if err != nil {
		t.Fatalf("Expected no error when stream exists, got: %v", err)
	}
	if pub == nil {
		t.Fatal("Expected publisher to be created")
	}
}

func TestPublisher_Publish_Success(t *testing.T) {
	mockJS := NewMockJetStream()
	logger := zap.NewNop()

	config := nats.PublisherConfig{
		StreamName:     "TEST_STREAM",
		StreamMaxAge:   24 * time.Hour,
		StreamMaxMsgs:  1000,
		PublishTimeout: 5 * time.Second,
	}

	pub, err := nats.NewPublisher(mockJS, config, logger)
	if err != nil {
		t.Fatalf("Failed to create publisher: %v", err)
	}

	subject := "OBSERVE.RUN.STARTED"
	msgID := "msg_123"
	data := []byte(`{"type":"run.started","id":"msg_123"}`)

	err = pub.Publish(context.Background(), subject, msgID, data)
	if err != nil {
		t.Fatalf("Expected no error, got: %v", err)
	}

	// Verify message was published
	messages := mockJS.GetPublishedMessages()
	if len(messages) == 0 {
		t.Error("Expected message to be published")
	}
	if len(messages) > 0 {
		if messages[0].Subject != subject {
			t.Errorf("Expected subject %s, got %s", subject, messages[0].Subject)
		}
		if string(messages[0].Data) != string(data) {
			t.Errorf("Expected data %s, got %s", string(data), string(messages[0].Data))
		}
	}
}

func TestPublisher_Publish_VerifyAck(t *testing.T) {
	mockJS := NewMockJetStream()
	logger := zap.NewNop()

	config := nats.PublisherConfig{
		StreamName:     "TEST_STREAM",
		StreamMaxAge:   24 * time.Hour,
		StreamMaxMsgs:  1000,
		PublishTimeout: 5 * time.Second,
	}

	pub, err := nats.NewPublisher(mockJS, config, logger)
	if err != nil {
		t.Fatalf("Failed to create publisher: %v", err)
	}

	subject := "OBSERVE.RUN.STARTED"
	msgID := "msg_456"
	data := []byte(`{"type":"run.started","id":"msg_456"}`)

	err = pub.Publish(context.Background(), subject, msgID, data)
	if err != nil {
		t.Fatalf("Expected no error on successful publish with ack, got: %v", err)
	}

	// Verify PubAck was received and processed
	// The mock returns a PubAck with Stream="MOCK" and Sequence=1
	// If the code properly handles the ack, it should succeed
	messages := mockJS.GetPublishedMessages()
	if len(messages) != 1 {
		t.Errorf("Expected 1 published message, got %d", len(messages))
	}
}

func TestPublisher_Publish_EmptySubject(t *testing.T) {
	mockJS := NewMockJetStream()
	logger := zap.NewNop()

	config := nats.PublisherConfig{
		StreamName:     "TEST_STREAM",
		StreamMaxAge:   24 * time.Hour,
		StreamMaxMsgs:  1000,
		PublishTimeout: 5 * time.Second,
	}

	pub, err := nats.NewPublisher(mockJS, config, logger)
	if err != nil {
		t.Fatalf("Failed to create publisher: %v", err)
	}

	err = pub.Publish(context.Background(), "", "msg_123", []byte("data"))
	if err == nil {
		t.Fatal("Expected error for empty subject")
	}
}

func TestPublisher_Publish_EmptyMsgID(t *testing.T) {
	mockJS := NewMockJetStream()
	logger := zap.NewNop()

	config := nats.PublisherConfig{
		StreamName:     "TEST_STREAM",
		StreamMaxAge:   24 * time.Hour,
		StreamMaxMsgs:  1000,
		PublishTimeout: 5 * time.Second,
	}

	pub, err := nats.NewPublisher(mockJS, config, logger)
	if err != nil {
		t.Fatalf("Failed to create publisher: %v", err)
	}

	err = pub.Publish(context.Background(), "OBSERVE.RUN.STARTED", "", []byte("data"))
	if err == nil {
		t.Fatal("Expected error for empty msgID")
	}
}

func TestPublisher_Publish_EmptyData(t *testing.T) {
	mockJS := NewMockJetStream()
	logger := zap.NewNop()

	config := nats.PublisherConfig{
		StreamName:     "TEST_STREAM",
		StreamMaxAge:   24 * time.Hour,
		StreamMaxMsgs:  1000,
		PublishTimeout: 5 * time.Second,
	}

	pub, err := nats.NewPublisher(mockJS, config, logger)
	if err != nil {
		t.Fatalf("Failed to create publisher: %v", err)
	}

	err = pub.Publish(context.Background(), "OBSERVE.RUN.STARTED", "msg_123", nil)
	if err == nil {
		t.Fatal("Expected error for empty data")
	}
}

func TestPublisher_Publish_ContextTimeout(t *testing.T) {
	mockJS := NewMockJetStream()
	logger := zap.NewNop()

	config := nats.PublisherConfig{
		StreamName:     "TEST_STREAM",
		StreamMaxAge:   24 * time.Hour,
		StreamMaxMsgs:  1000,
		PublishTimeout: 1 * time.Nanosecond, // Very short timeout
	}

	pub, err := nats.NewPublisher(mockJS, config, logger)
	if err != nil {
		t.Fatalf("Failed to create publisher: %v", err)
	}

	// Create context that will timeout
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Nanosecond)
	defer cancel()

	// Wait to ensure timeout
	time.Sleep(10 * time.Millisecond)

	err = pub.Publish(ctx, "OBSERVE.RUN.STARTED", "msg_123", []byte("data"))
	if err == nil {
		t.Error("Expected error for context timeout")
	}
}

func TestPublisher_EnsureStream_CreatesStream(t *testing.T) {
	mockJS := NewMockJetStream()
	logger := zap.NewNop()

	config := nats.PublisherConfig{
		StreamName:     "NEW_STREAM",
		StreamMaxAge:   24 * time.Hour,
		StreamMaxMsgs:  1000,
		PublishTimeout: 5 * time.Second,
	}

	_, err := nats.NewPublisher(mockJS, config, logger)
	if err != nil {
		t.Fatalf("Failed to create publisher: %v", err)
	}

	// Verify stream was created
	streams := mockJS.GetStreams()
	streamInfo, exists := streams["NEW_STREAM"]
	if !exists {
		t.Fatal("Expected stream to be created")
	}

	// Verify stream configuration
	if streamInfo.Config.Name != "NEW_STREAM" {
		t.Errorf("Expected stream name 'NEW_STREAM', got %s", streamInfo.Config.Name)
	}
	if streamInfo.Config.MaxAge != 24*time.Hour {
		t.Errorf("Expected max age 24h, got %v", streamInfo.Config.MaxAge)
	}
	if streamInfo.Config.MaxMsgs != 1000 {
		t.Errorf("Expected max msgs 1000, got %d", streamInfo.Config.MaxMsgs)
	}
}

func TestPublisher_EnsureStream_UsesExistingStream(t *testing.T) {
	mockJS := NewMockJetStream()
	logger := zap.NewNop()

	// Create stream first
	streamConfig := jetstream.StreamConfig{
		Name:     "EXISTING_STREAM",
		Subjects: []string{"OBSERVE.>"},
		Storage:  jetstream.FileStorage,
		MaxAge:   24 * time.Hour,
		MaxMsgs:  1000,
		Replicas: 1,
	}
	_, err := mockJS.AddStream(streamConfig)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}

	// Create publisher - should use existing stream
	config := nats.PublisherConfig{
		StreamName:     "EXISTING_STREAM",
		StreamMaxAge:   48 * time.Hour, // Different config
		StreamMaxMsgs:  2000,           // Different config
		PublishTimeout: 5 * time.Second,
	}

	pub, err := nats.NewPublisher(mockJS, config, logger)
	if err != nil {
		t.Fatalf("Expected no error, got: %v", err)
	}
	if pub == nil {
		t.Fatal("Expected publisher to be created")
	}

	// Verify stream still exists (wasn't recreated)
	streams := mockJS.GetStreams()
	if _, exists := streams["EXISTING_STREAM"]; !exists {
		t.Fatal("Expected stream to still exist")
	}
}

// A new stream is a work queue that refuses events when full, with the configured limits.
func TestPublisherCreatesAWorkQueue(t *testing.T) {
	js := NewMockJetStream()
	if _, err := nats.NewPublisher(js, limitsConfig(), zap.NewNop()); err != nil {
		t.Fatal(err)
	}
	cfg := js.GetStreams()["OBS"].Config
	if cfg.Retention != jetstream.WorkQueuePolicy || cfg.Discard != jetstream.DiscardNew {
		t.Fatalf("retention %v, discard %v; want a work queue that refuses new events", cfg.Retention, cfg.Discard)
	}
	if cfg.MaxMsgs != 10 || cfg.MaxBytes != 4<<30 || cfg.MaxAge != time.Hour {
		t.Fatalf("max_msgs %d, max_bytes %d, max_age %v", cfg.MaxMsgs, cfg.MaxBytes, cfg.MaxAge)
	}
}

func limitsConfig() nats.PublisherConfig {
	return nats.PublisherConfig{StreamName: "OBS", StreamMaxAge: time.Hour, StreamMaxMsgs: 10, StreamMaxBytes: 4 << 30, PublishTimeout: time.Second}
}

// An existing stream is brought to the configured limits once, and to the discard policy its
// retention needs. Everything else about it stays, its retention included.
func TestPublisherBringsAnExistingStreamToItsLimits(t *testing.T) {
	for name, tc := range map[string]struct {
		have    jetstream.StreamConfig
		updates int
		discard jetstream.DiscardPolicy
	}{
		"limits stream without caps": {
			have: jetstream.StreamConfig{}, updates: 1, discard: jetstream.DiscardOld,
		},
		"limits stream with a lower message limit": {
			have: jetstream.StreamConfig{MaxMsgs: 5, MaxBytes: 4 << 30}, updates: 1, discard: jetstream.DiscardOld,
		},
		"limits stream that refuses new events": {
			have: jetstream.StreamConfig{MaxMsgs: 10, MaxBytes: 4 << 30, Discard: jetstream.DiscardNew}, updates: 1, discard: jetstream.DiscardOld,
		},
		"limits stream as configured": {
			have: jetstream.StreamConfig{MaxMsgs: 10, MaxBytes: 4 << 30}, updates: 0, discard: jetstream.DiscardOld,
		},
		"work queue an older publisher set to drop its oldest": {
			have:    jetstream.StreamConfig{Retention: jetstream.WorkQueuePolicy, MaxMsgs: 10, MaxBytes: 4 << 30},
			updates: 1, discard: jetstream.DiscardNew,
		},
		"work queue as configured": {
			have:    jetstream.StreamConfig{Retention: jetstream.WorkQueuePolicy, MaxMsgs: 10, MaxBytes: 4 << 30, Discard: jetstream.DiscardNew},
			updates: 0, discard: jetstream.DiscardNew,
		},
	} {
		t.Run(name, func(t *testing.T) {
			js := NewMockJetStream()
			tc.have.Name, tc.have.Subjects, tc.have.MaxAge = "OBS", []string{"PARKED.>"}, 30*24*time.Hour
			if _, err := js.AddStream(tc.have); err != nil {
				t.Fatal(err)
			}
			for range 2 { // the second publisher finds nothing left to change
				if _, err := nats.NewPublisher(js, limitsConfig(), zap.NewNop()); err != nil {
					t.Fatal(err)
				}
			}
			if js.Updates() != tc.updates {
				t.Errorf("updates = %d, want %d", js.Updates(), tc.updates)
			}
			want := tc.have
			want.MaxMsgs, want.MaxBytes, want.Discard = 10, 4<<30, tc.discard
			if got := js.GetStreams()["OBS"].Config; !reflect.DeepEqual(got, want) {
				t.Errorf("stream = %+v\nwant     %+v", got, want)
			}
		})
	}
}

// A limit that is not configured is left as the stream has it.
func TestPublisherLeavesAnUnconfiguredLimit(t *testing.T) {
	js := NewMockJetStream()
	if _, err := js.AddStream(jetstream.StreamConfig{Name: "OBS", Subjects: []string{"OBSERVE.>"}, MaxMsgs: 7, MaxBytes: 9}); err != nil {
		t.Fatal(err)
	}
	config := limitsConfig()
	config.StreamMaxMsgs, config.StreamMaxBytes = 0, 0
	if _, err := nats.NewPublisher(js, config, zap.NewNop()); err != nil {
		t.Fatal(err)
	}
	if cfg := js.GetStreams()["OBS"].Config; js.Updates() != 0 || cfg.MaxMsgs != 7 || cfg.MaxBytes != 9 {
		t.Fatalf("updates %d, max_msgs %d, max_bytes %d", js.Updates(), cfg.MaxMsgs, cfg.MaxBytes)
	}
}

// A stream lost after start (deleted, or the server's store wiped) is created again by the next
// publish. It used to be ensured only in NewPublisher, so every event was refused until restart.
func TestPublisherRecreatesALostStream(t *testing.T) {
	mockJS := NewMockJetStream()
	mockJS.RequireStream()
	pub, err := nats.NewPublisher(mockJS, nats.PublisherConfig{
		StreamName: "TEST_STREAM", StreamMaxAge: time.Hour, PublishTimeout: time.Second,
	}, zap.NewNop())
	if err != nil {
		t.Fatalf("NewPublisher: %v", err)
	}
	if err := mockJS.DeleteStream(context.Background(), "TEST_STREAM"); err != nil {
		t.Fatal(err)
	}

	if err := pub.Publish(context.Background(), "test.subject", "id-1", []byte("x")); err != nil {
		t.Fatalf("publish after the stream was lost: %v", err)
	}
	if _, ok := mockJS.GetStreams()["TEST_STREAM"]; !ok {
		t.Fatal("stream not recreated")
	}
	if n := len(mockJS.GetPublishedMessages()); n != 1 {
		t.Fatalf("published %d messages, want 1", n)
	}
}

// An event the server never answered is sent once more within PublishTimeout. With no answer to that
// either, or once the caller's own deadline has passed, the publish fails.
func TestPublisherSendsAnUnansweredEventAgain(t *testing.T) {
	const timeout = 200 * time.Millisecond
	for name, tc := range map[string]struct {
		unanswered int
		callerWait time.Duration
		stored     int
	}{
		"answered the second time":             {unanswered: 1, callerWait: time.Minute, stored: 1},
		"never answered":                       {unanswered: 2, callerWait: time.Minute},
		"the caller stops waiting before that": {unanswered: 1, callerWait: timeout / 4},
	} {
		t.Run(name, func(t *testing.T) {
			js := NewMockJetStream()
			config := limitsConfig()
			config.PublishTimeout = timeout
			pub, err := nats.NewPublisher(js, config, zap.NewNop())
			if err != nil {
				t.Fatal(err)
			}
			js.LeaveUnanswered(tc.unanswered)
			ctx, cancel := context.WithTimeout(context.Background(), tc.callerWait)
			defer cancel()
			began := time.Now()
			err = pub.Publish(ctx, "test.subject", "id-1", []byte("x"))
			if took := time.Since(began); took > timeout+100*time.Millisecond {
				t.Errorf("took %v, more than PublishTimeout", took)
			}
			if stored := len(js.GetPublishedMessages()); stored != tc.stored {
				t.Errorf("stored %d events, want %d", stored, tc.stored)
			}
			if tc.stored == 1 && err != nil {
				t.Errorf("publish: %v", err)
			}
			if tc.stored == 0 && !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("got %v, want DeadlineExceeded", err)
			}
		})
	}
}

// When the stream cannot be created the publish still fails, with the original error.
func TestPublisherReportsAStreamItCannotRecreate(t *testing.T) {
	mockJS := NewMockJetStream()
	pub, err := nats.NewPublisher(mockJS, nats.PublisherConfig{
		StreamName: "TEST_STREAM", StreamMaxAge: time.Hour, PublishTimeout: time.Second,
	}, zap.NewNop())
	if err != nil {
		t.Fatalf("NewPublisher: %v", err)
	}
	mockJS.SetPublishError(jetstream.ErrNoStreamResponse)

	err = pub.Publish(context.Background(), "test.subject", "id-1", []byte("x"))
	if !errors.Is(err, jetstream.ErrNoStreamResponse) {
		t.Fatalf("got %v, want ErrNoStreamResponse", err)
	}
}

// The stream takes its replica count from NATS_STREAM_REPLICAS, like the platform's other streams.
func TestPublisherTakesReplicasFromTheEnvironment(t *testing.T) {
	t.Setenv("NATS_STREAM_REPLICAS", "3")
	mockJS := NewMockJetStream()
	if _, err := nats.NewPublisher(mockJS, nats.PublisherConfig{
		StreamName: "TEST_STREAM", StreamMaxAge: time.Hour, PublishTimeout: time.Second,
	}, zap.NewNop()); err != nil {
		t.Fatalf("NewPublisher: %v", err)
	}
	if got := mockJS.GetStreams()["TEST_STREAM"].Config.Replicas; got != 3 {
		t.Fatalf("replicas = %d, want 3", got)
	}
}

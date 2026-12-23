package tests

import (
	"context"
	"sync"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// PublishedMessage represents a message that was published to the mock
type PublishedMessage struct {
	Subject string
	Data    []byte
	MsgID   string
}

// MockJetStream is an in-memory jetstream.JetStream for unit tests. It implements the methods the
// observer's publisher calls (Stream, CreateStream, UpdateStream, DeleteStream, Publish,
// PublishMsg); any other method panics, through the nil embedded interface.
type MockJetStream struct {
	jetstream.JetStream

	mu            sync.Mutex
	streams       map[string]*jetstream.StreamInfo
	publishedMsgs []PublishedMessage
	publishErr    error // if non-nil, Publish returns this error
	updates       int   // UpdateStream calls
	// requireStream makes Publish behave like the server when no stream exists: the request
	// has no responders, which the client reports as ErrNoStreamResponse.
	requireStream bool
	// unanswered is how many of the next publishes get no answer: they end with their context.
	unanswered int
}

// LeaveUnanswered makes the next n publishes get no answer, as when the server drops them.
func (m *MockJetStream) LeaveUnanswered(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unanswered = n
}

// mockStream is the jetstream.Stream the mock returns: only Info and CachedInfo are implemented.
type mockStream struct {
	jetstream.Stream
	info *jetstream.StreamInfo
}

func (s *mockStream) Info(context.Context, ...jetstream.StreamInfoOpt) (*jetstream.StreamInfo, error) {
	return s.info, nil
}

func (s *mockStream) CachedInfo() *jetstream.StreamInfo { return s.info }

// RequireStream makes Publish fail with ErrNoStreamResponse while no stream exists.
func (m *MockJetStream) RequireStream() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requireStream = true
}

// SetPublishError configures the mock to return err from future Publish calls.
// Pass nil to reset to normal (success) behaviour.
func (m *MockJetStream) SetPublishError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.publishErr = err
}

// NewMockJetStream creates a new mock JetStream
func NewMockJetStream() *MockJetStream {
	return &MockJetStream{
		streams:       make(map[string]*jetstream.StreamInfo),
		publishedMsgs: make([]PublishedMessage, 0),
	}
}

// Stream returns the named stream or ErrStreamNotFound.
func (m *MockJetStream) Stream(_ context.Context, name string) (jetstream.Stream, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if info, exists := m.streams[name]; exists {
		copied := *info
		return &mockStream{info: &copied}, nil
	}
	return nil, jetstream.ErrStreamNotFound
}

// UpdateStream replaces an existing stream's config and counts the call.
func (m *MockJetStream) UpdateStream(_ context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	info, exists := m.streams[cfg.Name]
	if !exists {
		return nil, jetstream.ErrStreamNotFound
	}
	info.Config = cfg
	m.updates++
	return &mockStream{info: info}, nil
}

// Updates is how many times UpdateStream was called.
func (m *MockJetStream) Updates() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.updates
}

// CreateStream creates a new stream.
func (m *MockJetStream) CreateStream(_ context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	return m.AddStream(cfg)
}

// AddStream creates a new stream (a test helper; CreateStream calls it).
func (m *MockJetStream) AddStream(cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	info := &jetstream.StreamInfo{
		Config: cfg,
		State:  jetstream.StreamState{FirstSeq: 1},
	}
	m.streams[cfg.Name] = info
	return &mockStream{info: info}, nil
}

// DeleteStream removes a stream.
func (m *MockJetStream) DeleteStream(_ context.Context, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.streams, name)
	return nil
}

// Publish publishes a message and captures it for verification.
func (m *MockJetStream) Publish(ctx context.Context, subject string, data []byte, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	m.mu.Lock()
	if m.unanswered > 0 {
		m.unanswered--
		m.mu.Unlock()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	defer m.mu.Unlock()

	if m.publishErr != nil {
		return nil, m.publishErr
	}
	if m.requireStream && len(m.streams) == 0 {
		return nil, jetstream.ErrNoStreamResponse
	}

	// The message ID is set through an option whose value the client does not expose, so tests
	// check messages by their order and content.
	m.publishedMsgs = append(m.publishedMsgs, PublishedMessage{Subject: subject, Data: data})
	return &jetstream.PubAck{
		Stream:   "MOCK",
		Sequence: uint64(len(m.publishedMsgs)),
	}, nil
}

// PublishMsg publishes msg and captures it for verification.
func (m *MockJetStream) PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	return m.Publish(ctx, msg.Subject, msg.Data, opts...)
}

// GetPublishedMessages returns all published messages
func (m *MockJetStream) GetPublishedMessages() []PublishedMessage {
	m.mu.Lock()
	defer m.mu.Unlock()

	result := make([]PublishedMessage, len(m.publishedMsgs))
	copy(result, m.publishedMsgs)
	return result
}

// ClearPublishedMessages clears the published messages list
func (m *MockJetStream) ClearPublishedMessages() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.publishedMsgs = make([]PublishedMessage, 0)
}

// GetStreams returns all created streams
func (m *MockJetStream) GetStreams() map[string]*jetstream.StreamInfo {
	m.mu.Lock()
	defer m.mu.Unlock()

	result := make(map[string]*jetstream.StreamInfo)
	for k, v := range m.streams {
		result[k] = v
	}
	return result
}

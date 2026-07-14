package event

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

type fakeProducer struct {
	messages   []Message
	publishErr error
	closeCount int
}

func (p *fakeProducer) Publish(_ context.Context, message Message) error {
	p.messages = append(p.messages, Message{
		Key: append([]byte(nil), message.Key...), Value: append([]byte(nil), message.Value...),
	})
	return p.publishErr
}

func (p *fakeProducer) Close() error {
	p.closeCount++
	return nil
}

func openPublisherTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open("file:"+t.Name()+"?mode=memory&cache=shared"), &gorm.Config{TranslateError: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&Outbox{}); err != nil {
		t.Fatal(err)
	}
	return db
}

func appendTestEvent(t *testing.T, db *gorm.DB, eventID string) {
	t.Helper()
	now := time.Date(2026, time.July, 14, 12, 0, 0, 0, time.UTC)
	if err := NewGormRepository(db).Append(context.Background(), Outbox{
		EventID: eventID, EventType: NodeCreated, AggregateType: "node", AggregateID: "9",
		Payload:    json.RawMessage(`{"node_id":9,"name":"node-9","environment":"test"}`),
		OccurredAt: now, CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPublisherPublishesEnvelopeAndMarksEvent(t *testing.T) {
	db := openPublisherTestDB(t)
	appendTestEvent(t, db, "event-9")
	producer := &fakeProducer{}
	publisher, err := NewPublisher(NewGormRepository(db), producer, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}

	var item Outbox
	if err := db.First(&item).Error; err != nil {
		t.Fatal(err)
	}
	if item.Status != StatusPublished || item.Attempts != 1 || item.PublishedAt == nil {
		t.Fatalf("outbox=%#v", item)
	}
	if len(producer.messages) != 1 || string(producer.messages[0].Key) != "9" {
		t.Fatalf("messages=%#v", producer.messages)
	}
	var envelope Envelope
	if err := json.Unmarshal(producer.messages[0].Value, &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.EventID != "event-9" || envelope.EventType != NodeCreated || envelope.SchemaVersion != 1 || envelope.AggregateID != "9" {
		t.Fatalf("envelope=%#v", envelope)
	}
}

func TestPublisherPersistsRetryAfterPublishFailure(t *testing.T) {
	db := openPublisherTestDB(t)
	appendTestEvent(t, db, "event-retry")
	producer := &fakeProducer{publishErr: errors.New("broker unavailable")}
	publisher, err := NewPublisher(NewGormRepository(db), producer, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.runOne(context.Background()); err == nil {
		t.Fatal("expected publish error")
	}
	var item Outbox
	if err := db.First(&item).Error; err != nil {
		t.Fatal(err)
	}
	if item.Status != StatusPending || item.Attempts != 1 || item.LastError != "broker unavailable" || !item.NextAttemptAt.After(item.CreatedAt) {
		t.Fatalf("outbox=%#v", item)
	}
}

func TestClaimRecoversExpiredPublishingLease(t *testing.T) {
	db := openPublisherTestDB(t)
	now := time.Date(2026, time.July, 14, 10, 0, 0, 0, time.UTC)
	expiredAt := now.Add(-time.Second)
	item := Outbox{
		EventID: "expired-event", EventType: NodeCreated, AggregateType: "node", AggregateID: "21",
		Payload: json.RawMessage(`{"node_id":21}`), OccurredAt: now.Add(-time.Minute), CreatedAt: now.Add(-time.Minute),
		Status: StatusPublishing, Attempts: 1, LockToken: "dead-worker-token",
		LockedUntil: &expiredAt, NextAttemptAt: now.Add(time.Hour),
	}
	if err := db.Create(&item).Error; err != nil {
		t.Fatal(err)
	}
	claimed, err := NewGormRepository(db).Claim(context.Background(), now, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if claimed.ID != item.ID || claimed.Attempts != 2 || claimed.LockToken == item.LockToken {
		t.Fatalf("claimed=%#v", claimed)
	}
	if claimed.LockedUntil == nil || !claimed.LockedUntil.Equal(now.Add(15*time.Second)) {
		t.Fatalf("locked_until=%v", claimed.LockedUntil)
	}
}

func TestStalePublisherCannotFinishNewOwnersLease(t *testing.T) {
	db := openPublisherTestDB(t)
	now := time.Date(2026, time.July, 14, 10, 0, 0, 0, time.UTC)
	lockedUntil := now.Add(15 * time.Second)
	item := Outbox{
		EventID: "owned-event", EventType: NodeCreated, AggregateType: "node", AggregateID: "22",
		Payload: json.RawMessage(`{"node_id":22}`), OccurredAt: now, CreatedAt: now,
		Status: StatusPublishing, Attempts: 2, LockToken: "new-owner-token",
		LockedUntil: &lockedUntil, NextAttemptAt: now,
	}
	if err := db.Create(&item).Error; err != nil {
		t.Fatal(err)
	}
	if err := NewGormRepository(db).MarkPublished(context.Background(), item.ID, "old-owner-token", now); !errors.Is(err, ErrOutboxLeaseLost) {
		t.Fatalf("stale owner error=%v", err)
	}
	var stored Outbox
	if err := db.First(&stored, item.ID).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Status != StatusPublishing || stored.LockToken != "new-owner-token" || stored.PublishedAt != nil {
		t.Fatalf("stale publisher changed event: %#v", stored)
	}
}

func TestKafkaWriterUsesHashBalancerAndSynchronousAcks(t *testing.T) {
	writer := newKafkaWriter([]string{"127.0.0.1:9092"}, "pipeline.events")
	if _, ok := writer.Balancer.(*kafka.Hash); !ok {
		t.Fatalf("balancer=%T, want *kafka.Hash", writer.Balancer)
	}
	if writer.Async || writer.RequiredAcks != kafka.RequireAll || writer.AllowAutoTopicCreation {
		t.Fatalf("writer configuration=%#v", writer)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPublisherCloseIsIdempotent(t *testing.T) {
	db := openPublisherTestDB(t)
	producer := &fakeProducer{}
	publisher, err := NewPublisher(NewGormRepository(db), producer, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.Close(); err != nil {
		t.Fatal(err)
	}
	if err := publisher.Close(); err != nil {
		t.Fatal(err)
	}
	if producer.closeCount != 1 {
		t.Fatalf("producer close count=%d", producer.closeCount)
	}
}

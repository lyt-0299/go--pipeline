package event

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

type fakeProducer struct {
	messages []Message
	err      error
}

func (p *fakeProducer) Publish(_ context.Context, message Message) error {
	p.messages = append(p.messages, message)
	return p.err
}
func (*fakeProducer) Close() error { return nil }

func newOutboxDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open("file:"+t.Name()+"?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&Outbox{}); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestOutboxWorkerPublishesAndMarksEvent(t *testing.T) {
	db := newOutboxDB(t)
	if err := EnqueueRunFinished(db, "pipeline.events", RunFinishedPayload{
		RunID: 9, DefinitionID: 3, DefinitionVersion: 1, Environment: "test",
		Status: "succeeded", FinishedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	producer := &fakeProducer{}
	worker := NewWorker(NewGormRepository(db), producer, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	var item Outbox
	if err := db.First(&item).Error; err != nil {
		t.Fatal(err)
	}
	if item.Status != StatusPublished || item.Attempts != 1 || item.PublishedAt == nil || len(producer.messages) != 1 {
		t.Fatalf("event=%#v messages=%#v", item, producer.messages)
	}
	if string(producer.messages[0].Key) != "9" {
		t.Fatalf("message key=%q", producer.messages[0].Key)
	}
}

func TestOutboxWorkerPersistsRetryAfterPublishFailure(t *testing.T) {
	db := newOutboxDB(t)
	if err := EnqueueRunFinished(db, "pipeline.events", RunFinishedPayload{
		RunID: 10, DefinitionID: 3, DefinitionVersion: 1, Environment: "test",
		Status: "failed", FinishedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	producer := &fakeProducer{err: errors.New("broker unavailable")}
	worker := NewWorker(NewGormRepository(db), producer, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := worker.runOne(context.Background()); err == nil {
		t.Fatal("expected publish error")
	}
	var item Outbox
	if err := db.First(&item).Error; err != nil {
		t.Fatal(err)
	}
	if item.Status != StatusPending || item.Attempts != 1 || item.LastError != "broker unavailable" || !item.NextAttemptAt.After(item.CreatedAt) {
		t.Fatalf("event=%#v", item)
	}
}

func TestClaimRecoversExpiredPublishingLease(t *testing.T) {
	db := newOutboxDB(t)
	now := time.Date(2026, time.July, 13, 10, 0, 0, 0, time.UTC)
	expiredAt := now.Add(-time.Second)
	item := Outbox{
		ID: "expired-event", Topic: "pipeline.events", EventType: "pipeline.run.finished.v1",
		AggregateType: "pipeline_run", AggregateID: "21", MessageKey: "21", Payload: `{}`,
		Status: StatusPublishing, Attempts: 1, LockToken: "dead-worker-token",
		LockedUntil: &expiredAt, NextAttemptAt: now.Add(time.Hour), CreatedAt: now.Add(-time.Minute),
	}
	if err := db.Create(&item).Error; err != nil {
		t.Fatal(err)
	}

	// publishing 租约已经过期时，新 Dispatcher 必须能重新领取，而不是让事件永久卡住。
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
	db := newOutboxDB(t)
	now := time.Date(2026, time.July, 13, 10, 0, 0, 0, time.UTC)
	lockedUntil := now.Add(15 * time.Second)
	item := Outbox{
		ID: "owned-event", Topic: "pipeline.events", EventType: "pipeline.run.finished.v1",
		AggregateType: "pipeline_run", AggregateID: "22", MessageKey: "22", Payload: `{}`,
		Status: StatusPublishing, Attempts: 2, LockToken: "new-owner-token",
		LockedUntil: &lockedUntil, NextAttemptAt: now, CreatedAt: now.Add(-time.Minute),
	}
	if err := db.Create(&item).Error; err != nil {
		t.Fatal(err)
	}

	// 旧 Dispatcher 即使晚到，也不能用过期 token 把新 owner 的事件标成 published。
	err := NewGormRepository(db).MarkPublished(context.Background(), item.ID, "old-owner-token", now)
	if err == nil {
		t.Fatal("expected stale outbox lease error")
	}
	var stored Outbox
	if err := db.First(&stored, "id = ?", item.ID).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Status != StatusPublishing || stored.LockToken != "new-owner-token" || stored.PublishedAt != nil {
		t.Fatalf("stale publisher changed event: %#v", stored)
	}
}

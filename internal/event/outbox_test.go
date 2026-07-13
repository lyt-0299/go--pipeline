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

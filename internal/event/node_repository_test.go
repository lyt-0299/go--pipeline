package event

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"gitee.com/nanchu7653072/go--pipeline/internal/node"
)

func TestNodeRepositoryCreatesNodeAndOutboxInOneTransaction(t *testing.T) {
	db := openEventTestDB(t)
	now := time.Date(2026, 7, 14, 8, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	repo := newNodeRepository(db, func() (string, error) { return "event-1", nil }, func() time.Time { return now })
	item := &node.Node{
		CMDBAssetID: 101, Name: "test-node-01", Address: "10.0.0.1:9000",
		Environment: "test", DesiredState: node.DesiredActive, Labels: map[string]string{}, Capacity: 2,
	}

	if err := repo.Create(context.Background(), item); err != nil {
		t.Fatal(err)
	}
	if item.ID == 0 {
		t.Fatal("node id was not populated")
	}
	var outbox Outbox
	if err := db.First(&outbox).Error; err != nil {
		t.Fatal(err)
	}
	if outbox.EventID != "event-1" || outbox.EventType != NodeCreated || outbox.AggregateID != fmt.Sprint(item.ID) {
		t.Fatalf("outbox=%#v", outbox)
	}
	if !outbox.OccurredAt.Equal(now.UTC()) || outbox.PublishedAt != nil {
		t.Fatalf("outbox time=%s published=%v", outbox.OccurredAt, outbox.PublishedAt)
	}
	var payload NodeCreatedPayload
	if err := json.Unmarshal(outbox.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.NodeID != item.ID || payload.CMDBAssetID != 101 || payload.Environment != "test" {
		t.Fatalf("payload=%#v", payload)
	}
}

func TestNodeRepositoryRollsBackNodeWhenEventIDGenerationFails(t *testing.T) {
	db := openEventTestDB(t)
	repo := newNodeRepository(db,
		func() (string, error) { return "", errors.New("entropy unavailable") },
		func() time.Time { return time.Now() },
	)
	item := &node.Node{
		CMDBAssetID: 101, Name: "test-node-02", Address: "10.0.0.2:9000",
		Environment: "test", DesiredState: node.DesiredActive, Labels: map[string]string{}, Capacity: 1,
	}

	if err := repo.Create(context.Background(), item); err == nil {
		t.Fatal("expected event id failure")
	}
	assertRowCount(t, db, &node.Node{}, 0)
	assertRowCount(t, db, &Outbox{}, 0)
}

func openEventTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := fmt.Sprintf("file:event-%s?mode=memory&cache=shared", t.Name())
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{TranslateError: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&node.Node{}, &Outbox{}); err != nil {
		t.Fatal(err)
	}
	return db
}

func assertRowCount(t *testing.T, db *gorm.DB, model any, want int64) {
	t.Helper()
	var got int64
	if err := db.Model(model).Count(&got).Error; err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("row count=%d, want %d", got, want)
	}
}

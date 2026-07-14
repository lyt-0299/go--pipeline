package job

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func TestGormRepositoryClaimAndFinishProtectState(t *testing.T) {
	db := openJobTestDB(t)
	repo := NewGormRepository(db)
	item := Job{
		Kind: KindNodeSnapshot, NodeID: 1, Environment: "test",
		Status: StatusQueued, CreatedBy: 2, RequestID: "request-1",
	}
	if err := repo.Create(context.Background(), &item); err != nil {
		t.Fatal(err)
	}

	startedAt := time.Date(2026, 7, 14, 8, 0, 0, 0, time.UTC)
	claimed, err := repo.ClaimNext(context.Background(), startedAt)
	if err != nil {
		t.Fatal(err)
	}
	if claimed.ID != item.ID || claimed.Status != StatusRunning || claimed.Attempt != 1 ||
		claimed.StartedAt == nil || !claimed.StartedAt.Equal(startedAt) {
		t.Fatalf("claimed=%#v", claimed)
	}
	if _, err := repo.ClaimNext(context.Background(), startedAt); !errors.Is(err, ErrNoJob) {
		t.Fatalf("second claim error=%v", err)
	}
	if err := repo.Finish(context.Background(), item.ID, StatusQueued, nil, "", "", startedAt); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("invalid finish error=%v", err)
	}

	result := json.RawMessage(`{"node_id":1}`)
	finishedAt := startedAt.Add(time.Second)
	if err := repo.Finish(context.Background(), item.ID, StatusSucceeded, result, "", "", finishedAt); err != nil {
		t.Fatal(err)
	}
	if err := repo.Finish(context.Background(), item.ID, StatusFailed, nil, ErrorCodeExecutionFailed, "late worker", finishedAt); !errors.Is(err, ErrStateChanged) {
		t.Fatalf("late finish error=%v", err)
	}
	stored, err := repo.Get(context.Background(), item.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != StatusSucceeded || string(stored.Result) != string(result) || stored.FinishedAt == nil {
		t.Fatalf("stored=%#v", stored)
	}
}

func TestGormRepositoryWildcardScopeCanAppearWithSpecificValues(t *testing.T) {
	db := openJobTestDB(t)
	repo := NewGormRepository(db)
	for index, environment := range []string{"test", "prod"} {
		item := Job{
			Kind: KindNodeSnapshot, NodeID: uint(index + 1), Environment: environment,
			Status: StatusQueued, CreatedBy: 1, RequestID: fmt.Sprintf("request-%d", index+1),
		}
		if err := repo.Create(context.Background(), &item); err != nil {
			t.Fatal(err)
		}
	}
	items, total, err := repo.List(context.Background(), Filter{
		Environments: []string{"test", "*"}, Page: 1, Size: 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if total != 2 || len(items) != 2 {
		t.Fatalf("total=%d items=%d", total, len(items))
	}
}

func openJobTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := fmt.Sprintf("file:job-%s?mode=memory&cache=shared", t.Name())
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{
		TranslateError: true,
		NowFunc:        func() time.Time { return time.Now().UTC() },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&Job{}); err != nil {
		t.Fatal(err)
	}
	return db
}

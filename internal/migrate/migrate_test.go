package migrate

import (
	"context"
	"errors"
	"testing"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"gitee.com/nanchu7653072/go--pipeline/internal/event"
)

func testDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open("file:"+t.Name()+"?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

func TestRunIsIdempotentRecordsVersionsAndCurrentModels(t *testing.T) {
	db := testDB(t)
	for range 2 {
		if err := Run(context.Background(), db); err != nil {
			t.Fatal(err)
		}
	}
	var count int64
	if err := db.Model(&Applied{}).Count(&count).Error; err != nil || count != int64(len(migrations)) {
		t.Fatalf("migration rows=%d error=%v", count, err)
	}
	if !db.Migrator().HasTable(&event.Outbox{}) {
		t.Fatal("event_outbox was not migrated")
	}
	if err := Verify(context.Background(), db); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyFailsBeforeMigration(t *testing.T) {
	if err := Verify(context.Background(), testDB(t)); err == nil {
		t.Fatal("expected missing migration history")
	}
}

func TestFailedMigrationDoesNotRecordVersion(t *testing.T) {
	db := testDB(t)
	boom := errors.New("ddl failed")
	err := run(context.Background(), db, []migration{{version: "999_fail", descriptor: "intentional-failure-v1", up: func(*gorm.DB) error { return boom }}})
	if !errors.Is(err, boom) {
		t.Fatalf("error=%v", err)
	}
	var count int64
	if err := db.Model(&Applied{}).Where("version = ?", "999_fail").Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("count=%d error=%v", count, err)
	}
}

func TestRunRejectsChangedPublishedMigration(t *testing.T) {
	db := testDB(t)
	item := migration{version: "999_contract", descriptor: "original", up: func(*gorm.DB) error { return nil }}
	if err := run(context.Background(), db, []migration{item}); err != nil {
		t.Fatal(err)
	}
	item.descriptor = "edited-after-release"
	if err := run(context.Background(), db, []migration{item}); err == nil {
		t.Fatal("editing a published migration descriptor must fail")
	}
}

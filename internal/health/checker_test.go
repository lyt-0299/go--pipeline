package health

import (
	"context"
	"testing"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func TestReadyFailsAfterDatabasePoolIsClosed(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:health?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	checker := New(db)
	if err := checker.Ready(context.Background()); err != nil {
		t.Fatalf("ready database: %v", err)
	}
	sqlDB, _ := db.DB()
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}
	if err := checker.Ready(context.Background()); err == nil {
		t.Fatal("expected closed database to fail readiness")
	}
}

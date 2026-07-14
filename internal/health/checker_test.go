package health

import (
	"context"
	"errors"
	"testing"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func TestCheckerReportsVerificationFailure(t *testing.T) {
	gormDB, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := gormDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	boom := errors.New("migration missing")
	err = New(sqlDB, func(context.Context) error { return boom }).Check(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("error=%v", err)
	}
}

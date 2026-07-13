package migrate

import (
	"context"
	"testing"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func TestRunIsIdempotentAndRecordsEveryVersionOnce(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:migrations?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := Run(context.Background(), db); err != nil {
			t.Fatal(err)
		}
	}
	var count int64
	if err := db.Model(&Applied{}).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	if count != int64(len(migrations)) {
		t.Fatalf("migration rows=%d want=%d", count, len(migrations))
	}
}

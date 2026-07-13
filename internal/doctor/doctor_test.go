package doctor

import (
	"context"
	"path/filepath"
	"testing"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"gitee.com/nanchu7653072/go--pipeline/internal/config"
)

func TestRunChecksExistingSQLiteWithoutChangingSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "doctor.db")
	db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("CREATE TABLE evidence (id INTEGER PRIMARY KEY)").Error; err != nil {
		t.Fatal(err)
	}
	report := Run(context.Background(), config.Config{DBDSN: path, KubeMode: "disabled"})
	if !report.Healthy || len(report.Checks) != 4 || report.Checks[3].Status != "skipped" {
		t.Fatalf("report=%#v", report)
	}
	var count int64
	if err := db.Raw("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='evidence'").Scan(&count).Error; err != nil || count != 1 {
		t.Fatalf("doctor changed database: count=%d error=%v", count, err)
	}
}

func TestRunFailsWhenDatabaseDoesNotExist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.db")
	report := Run(context.Background(), config.Config{DBDSN: path, KubeMode: "disabled"})
	if report.Healthy {
		t.Fatalf("report=%#v", report)
	}
}

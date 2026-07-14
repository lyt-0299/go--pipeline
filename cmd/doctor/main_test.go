package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"gitee.com/nanchu7653072/go--pipeline/internal/doctor"
	"gitee.com/nanchu7653072/go--pipeline/internal/migrate"
)

func TestRunWritesOneJSONDocumentAndReturnsZero(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pipeline.db")
	db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := migrate.Run(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PIPELINE_DB_DSN", path)
	t.Setenv("PIPELINE_KUBE_MODE", "disabled")
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), &stdout, &stderr); code != 0 {
		t.Fatalf("code=%d stderr=%q stdout=%q", code, stderr.String(), stdout.String())
	}
	var report doctor.Report
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || !report.Healthy() {
		t.Fatalf("decode=%v report=%#v", err, report)
	}
}

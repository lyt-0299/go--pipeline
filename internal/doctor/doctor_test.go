package doctor

import (
	"context"
	"os"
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

func TestRunChecksKubeconfigAsReadableNonEmptyRegularFile(t *testing.T) {
	directory := t.TempDir()
	databasePath := filepath.Join(directory, "doctor.db")
	if err := os.WriteFile(databasePath, []byte("not-used-by-this-focused-assertion"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, item := range []struct {
		name       string
		prepare    func(t *testing.T) string
		wantStatus string
	}{
		{
			name: "non-empty regular file",
			prepare: func(t *testing.T) string {
				path := filepath.Join(directory, "valid.kubeconfig")
				if err := os.WriteFile(path, []byte("apiVersion: v1\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				return path
			},
			wantStatus: "passed",
		},
		{
			name: "empty file",
			prepare: func(t *testing.T) string {
				path := filepath.Join(directory, "empty.kubeconfig")
				if err := os.WriteFile(path, nil, 0o600); err != nil {
					t.Fatal(err)
				}
				return path
			},
			wantStatus: "failed",
		},
		{
			name:       "directory",
			prepare:    func(*testing.T) string { return directory },
			wantStatus: "failed",
		},
	} {
		t.Run(item.name, func(t *testing.T) {
			// 直接测窄函数，避免数据库检查结果掩盖 kubeconfig 的判断。
			err := checkKubeconfig(item.prepare(t))
			if item.wantStatus == "passed" && err != nil {
				t.Fatalf("expected passed, got %v", err)
			}
			if item.wantStatus == "failed" && err == nil {
				t.Fatal("expected kubeconfig check failure")
			}
		})
	}
}

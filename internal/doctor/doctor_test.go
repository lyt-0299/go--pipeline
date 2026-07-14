package doctor

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"gitee.com/nanchu7653072/go--pipeline/internal/config"
	"gitee.com/nanchu7653072/go--pipeline/internal/migrate"
)

func TestRunInspectsMigratedSQLiteWithoutChangingSchema(t *testing.T) {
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
	report := Run(context.Background(), config.Config{DBDSN: path, KubeMode: "disabled"})
	if !report.Healthy() || len(report.Checks) != 5 || report.Checks[4].Status != Skipped {
		t.Fatalf("report=%#v", report)
	}
	uriReport := Run(context.Background(), config.Config{DBDSN: "file:" + path, KubeMode: "disabled"})
	if !uriReport.Healthy() {
		t.Fatalf("file URI report=%#v", uriReport)
	}
	if !db.Migrator().HasTable("schema_migrations") {
		t.Fatal("migration history disappeared")
	}
}

func TestRunDoesNotCreateMissingDatabaseForPlainOrFileDSN(t *testing.T) {
	for _, prefix := range []string{"", "file:"} {
		t.Run(prefix, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "missing.db")
			report := Run(context.Background(), config.Config{DBDSN: prefix + path, KubeMode: "disabled"})
			if report.Healthy() {
				t.Fatalf("report=%#v", report)
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("Doctor created missing database: %v", err)
			}
		})
	}
}

func TestRunRejectsIndependentMemoryDatabase(t *testing.T) {
	report := Run(context.Background(), config.Config{DBDSN: ":memory:", KubeMode: "disabled"})
	if report.Healthy() || report.Checks[1].Code != "INVALID_DATABASE_PATH" {
		t.Fatalf("report=%#v", report)
	}
}

func TestKubeconfigCheckParsesLocally(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config")
	data := []byte(`apiVersion: v1
kind: Config
current-context: test
clusters:
- name: local
  cluster:
    server: https://127.0.0.1:6443
contexts:
- name: test
  context:
    cluster: local
    user: operator
users:
- name: operator
  user:
    token: example
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	outcome := kubernetesCheck(config.Config{KubeMode: "kubeconfig", Kubeconfig: path}).Run(context.Background())
	if outcome.Status != Passed {
		t.Fatalf("outcome=%#v", outcome)
	}
}

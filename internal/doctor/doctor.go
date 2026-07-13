package doctor

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"gitee.com/nanchu7653072/go--pipeline/internal/config"
)

type Check struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail"`
}

type Report struct {
	Healthy bool    `json:"healthy"`
	Checks  []Check `json:"checks"`
}

func Run(ctx context.Context, cfg config.Config) Report {
	report := Report{Healthy: true}
	add := func(name, status, detail string) {
		report.Checks = append(report.Checks, Check{Name: name, Status: status, Detail: detail})
		if status == "failed" {
			report.Healthy = false
		}
	}
	add("configuration", "passed", "environment variables parsed successfully")

	if err := checkDataDirectory(cfg.DBDSN); err != nil {
		add("data_directory", "failed", err.Error())
	} else {
		add("data_directory", "passed", "database directory accepts a temporary probe file")
	}
	if err := checkDatabase(ctx, cfg.DBDSN); err != nil {
		add("database", "failed", err.Error())
	} else {
		add("database", "passed", "SQLite database opened read-only and answered SELECT 1")
	}

	switch cfg.KubeMode {
	case "disabled":
		add("kubernetes", "skipped", "integration is disabled by configuration")
	case "kubeconfig":
		if err := checkKubeconfig(cfg.Kubeconfig); err != nil {
			add("kubernetes", "failed", err.Error())
		} else {
			add("kubernetes", "passed", "kubeconfig is a readable, non-empty regular file; Doctor does not contact the cluster")
		}
	case "incluster":
		if os.Getenv("KUBERNETES_SERVICE_HOST") == "" {
			add("kubernetes", "failed", "incluster mode has no KUBERNETES_SERVICE_HOST")
		} else {
			add("kubernetes", "passed", "in-cluster environment variables are present")
		}
	}
	return report
}

func checkKubeconfig(path string) error {
	// os.Open 比 os.Stat 多证明一件事：运行 Doctor 的用户确实能读取该路径。
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open kubeconfig: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat kubeconfig: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("kubeconfig is not a regular file")
	}
	var probe [1]byte
	// 这里只验证文件非空，不在 Doctor 里重复 client-go 的完整 YAML 解析逻辑。
	if _, err := io.ReadFull(file, probe[:]); err != nil {
		return fmt.Errorf("read kubeconfig: %w", err)
	}
	return nil
}

func checkDataDirectory(dsn string) error {
	if dsn == ":memory:" || strings.HasPrefix(dsn, "file:") {
		return nil
	}
	directory := filepath.Dir(dsn)
	probe, err := os.CreateTemp(directory, ".pipeline-doctor-*")
	if err != nil {
		return fmt.Errorf("database directory is not writable: %w", err)
	}
	name := probe.Name()
	if err := probe.Close(); err != nil {
		_ = os.Remove(name)
		return fmt.Errorf("close directory probe: %w", err)
	}
	if err := os.Remove(name); err != nil {
		return fmt.Errorf("remove directory probe: %w", err)
	}
	return nil
}

func checkDatabase(ctx context.Context, dsn string) error {
	checkDSN := dsn
	if dsn != ":memory:" && !strings.HasPrefix(dsn, "file:") {
		absolute, err := filepath.Abs(dsn)
		if err != nil {
			return fmt.Errorf("resolve database path: %w", err)
		}
		if _, err := os.Stat(absolute); err != nil {
			return fmt.Errorf("database file does not exist: %w", err)
		}
		// mode=ro 保证 Doctor 不会意外创建新数据库或修改业务表。
		checkDSN = "file:" + absolute + "?mode=ro"
	}
	db, err := sql.Open("sqlite3", checkDSN)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()
	checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var one int
	if err := db.QueryRowContext(checkCtx, "SELECT 1").Scan(&one); err != nil {
		return fmt.Errorf("query database: %w", err)
	}
	return nil
}

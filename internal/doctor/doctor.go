package doctor

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"gitee.com/nanchu7653072/go--pipeline/internal/config"
	"gitee.com/nanchu7653072/go--pipeline/internal/migrate"
)

const (
	SchemaVersion = "v1"
	Passed        = "passed"
	Failed        = "failed"
	Skipped       = "skipped"
)

type Result struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Required   bool   `json:"required"`
	DurationMS int64  `json:"duration_ms"`
	Code       string `json:"code,omitempty"`
	Message    string `json:"message"`
}

type Report struct {
	SchemaVersion string   `json:"schema_version"`
	Status        string   `json:"status"`
	Checks        []Result `json:"checks"`
}

func (r Report) Healthy() bool {
	if len(r.Checks) == 0 || r.Status != Passed {
		return false
	}
	for _, check := range r.Checks {
		if check.Required && check.Status != Passed {
			return false
		}
	}
	return true
}

type Outcome struct {
	Status  string
	Code    string
	Message string
}

type Check interface {
	Name() string
	Required() bool
	Run(context.Context) Outcome
}

type check struct {
	name     string
	required bool
	run      func(context.Context) Outcome
}

func (c check) Name() string                    { return c.name }
func (c check) Required() bool                  { return c.required }
func (c check) Run(ctx context.Context) Outcome { return c.run(ctx) }

type Runner struct {
	checks          []Check
	perCheckTimeout time.Duration
}

func New(perCheckTimeout time.Duration, checks ...Check) *Runner {
	if perCheckTimeout <= 0 {
		perCheckTimeout = 3 * time.Second
	}
	return &Runner{checks: append([]Check(nil), checks...), perCheckTimeout: perCheckTimeout}
}

func (r *Runner) Run(ctx context.Context) Report {
	report := Report{SchemaVersion: SchemaVersion, Status: Passed, Checks: make([]Result, 0, len(r.checks))}
	if len(r.checks) == 0 {
		report.Status = Failed
		return report
	}
	for _, item := range r.checks {
		result := Result{Name: item.Name(), Required: item.Required(), Status: Failed}
		if err := ctx.Err(); err != nil {
			result.Code, result.Message = contextCode(err)
		} else {
			started := time.Now()
			checkCtx, cancel := context.WithTimeout(ctx, r.perCheckTimeout)
			outcome := item.Run(checkCtx)
			cancel()
			result.Status, result.Code, result.Message = outcome.Status, outcome.Code, outcome.Message
			result.DurationMS = time.Since(started).Milliseconds()
		}
		if result.Required && result.Status != Passed {
			report.Status = Failed
		}
		report.Checks = append(report.Checks, result)
	}
	return report
}

func contextCode(err error) (string, string) {
	if errors.Is(err, context.DeadlineExceeded) {
		return "TIMEOUT", "check did not finish before the deadline"
	}
	return "CONTEXT_CANCELED", "check was canceled before it started"
}

func Run(ctx context.Context, cfg config.Config) Report {
	checks := []Check{
		check{name: "configuration", required: true, run: func(context.Context) Outcome {
			return Outcome{Status: Passed, Message: "environment configuration parsed successfully"}
		}},
		check{name: "data_directory", required: true, run: func(context.Context) Outcome {
			if _, err := sqliteLocation(cfg.DBDSN); err != nil {
				return Outcome{Status: Failed, Code: "INVALID_DATABASE_PATH", Message: safePathMessage(err)}
			}
			return Outcome{Status: Passed, Message: "database parent directory exists; no write probe was performed"}
		}},
		check{name: "database", required: true, run: func(checkCtx context.Context) Outcome {
			db, err := openReadOnly(cfg.DBDSN)
			if err != nil {
				return Outcome{Status: Failed, Code: "DATABASE_UNAVAILABLE", Message: "existing SQLite database could not be opened read-only"}
			}
			defer db.Close()
			var one int
			if err := db.QueryRowContext(checkCtx, "SELECT 1").Scan(&one); err != nil {
				return Outcome{Status: Failed, Code: ioCode(checkCtx, err, "DATABASE_UNAVAILABLE"), Message: "SQLite did not answer the read-only probe"}
			}
			return Outcome{Status: Passed, Message: "existing SQLite database answered a read-only query"}
		}},
		check{name: "migrations", required: true, run: func(checkCtx context.Context) Outcome {
			db, err := openReadOnly(cfg.DBDSN)
			if err != nil {
				return Outcome{Status: Failed, Code: "MIGRATION_REQUIRED", Message: "migration history could not be inspected"}
			}
			defer db.Close()
			if err := migrate.VerifySQL(checkCtx, db); err != nil {
				return Outcome{Status: Failed, Code: ioCode(checkCtx, err, "MIGRATION_REQUIRED"), Message: "required database migrations are not fully applied"}
			}
			return Outcome{Status: Passed, Message: "all required migration versions are applied"}
		}},
		kubernetesCheck(cfg),
	}
	return New(3*time.Second, checks...).Run(ctx)
}

func safePathMessage(err error) string {
	if errors.Is(err, errMemoryDatabase) {
		return "independent Doctor cannot inspect an in-memory SQLite database"
	}
	return "database directory or file path is unavailable"
}

func ioCode(ctx context.Context, err error, fallback string) string {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "TIMEOUT"
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return "CONTEXT_CANCELED"
	}
	return fallback
}

var errMemoryDatabase = errors.New("in-memory sqlite is not inspectable from another process")

func sqliteLocation(dsn string) (string, error) {
	if dsn == ":memory:" || strings.HasPrefix(dsn, "file::memory:") || strings.Contains(dsn, "mode=memory") {
		return "", errMemoryDatabase
	}
	raw := dsn
	if strings.HasPrefix(raw, "file:") {
		raw = strings.TrimPrefix(raw, "file:")
		raw, _, _ = strings.Cut(raw, "?")
		decoded, err := url.PathUnescape(raw)
		if err != nil {
			return "", fmt.Errorf("decode sqlite path: %w", err)
		}
		raw = decoded
	}
	if strings.TrimSpace(raw) == "" {
		return "", fmt.Errorf("sqlite path is empty")
	}
	absolute, err := filepath.Abs(raw)
	if err != nil {
		return "", fmt.Errorf("resolve sqlite path: %w", err)
	}
	directory := filepath.Dir(absolute)
	info, err := os.Stat(directory)
	if err != nil {
		return "", fmt.Errorf("stat sqlite directory: %w", err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("sqlite parent is not a directory")
	}
	return absolute, nil
}

func openReadOnly(dsn string) (*sql.DB, error) {
	path, err := sqliteLocation(dsn)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite file: %w", err)
	}
	info, statErr := file.Stat()
	closeErr := file.Close()
	if statErr != nil {
		return nil, fmt.Errorf("stat sqlite file: %w", statErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close sqlite file probe: %w", closeErr)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("sqlite path is not a regular file")
	}
	query := url.Values{"mode": {"ro"}, "_query_only": {"1"}}
	db, err := sql.Open("sqlite3", "file:"+url.PathEscape(path)+"?"+query.Encode())
	if err != nil {
		return nil, fmt.Errorf("open sqlite read-only handle: %w", err)
	}
	return db, nil
}

func kubernetesCheck(cfg config.Config) Check {
	return check{name: "kubernetes", required: cfg.KubeMode != "disabled", run: func(context.Context) Outcome {
		switch cfg.KubeMode {
		case "disabled":
			return Outcome{Status: Skipped, Code: "DISABLED", Message: "Kubernetes integration is disabled"}
		case "kubeconfig":
			raw, err := clientcmd.LoadFromFile(cfg.Kubeconfig)
			if err != nil {
				return Outcome{Status: Failed, Code: "INVALID_KUBECONFIG", Message: "kubeconfig could not be loaded and parsed"}
			}
			if _, err := clientcmd.NewDefaultClientConfig(*raw, &clientcmd.ConfigOverrides{}).ClientConfig(); err != nil {
				return Outcome{Status: Failed, Code: "INVALID_KUBECONFIG", Message: "kubeconfig current context is incomplete"}
			}
			return Outcome{Status: Passed, Message: "kubeconfig parsed locally; Kubernetes API was not contacted"}
		case "incluster":
			if _, err := rest.InClusterConfig(); err != nil {
				return Outcome{Status: Failed, Code: "INVALID_INCLUSTER_CONFIG", Message: "in-cluster ServiceAccount configuration is unavailable"}
			}
			return Outcome{Status: Passed, Message: "in-cluster configuration is present; Kubernetes API was not contacted"}
		default:
			return Outcome{Status: Failed, Code: "INVALID_KUBE_MODE", Message: "Kubernetes mode is unsupported"}
		}
	}}
}

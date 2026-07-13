package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"gitee.com/nanchu7653072/go--pipeline/internal/config"
	"gitee.com/nanchu7653072/go--pipeline/internal/doctor"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration: failed: %v\n", err)
		os.Exit(1)
	}
	report := doctor.Run(context.Background(), cfg)
	// JSON 输出方便 CI、systemd ExecStartPre 或 Kubernetes Job 结构化收集。
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		fmt.Fprintf(os.Stderr, "encode report: %v\n", err)
		os.Exit(1)
	}
	if !report.Healthy {
		os.Exit(1)
	}
}

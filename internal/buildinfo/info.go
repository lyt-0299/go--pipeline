package buildinfo

import "runtime"

// Version、Commit 和 BuildTime 在构建时通过 -ldflags -X 覆盖。
// 保留 dev/unknown 默认值，让 go run 和单元测试不需要特殊脚本。
var (
	Version   = "dev"
	Commit    = "unknown"
	BuildTime = "unknown"
)

type Info struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	BuildTime string `json:"build_time"`
	GoVersion string `json:"go_version"`
}

func Current() Info {
	return Info{Version: Version, Commit: Commit, BuildTime: BuildTime, GoVersion: runtime.Version()}
}

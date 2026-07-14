package buildinfo

import (
	"strings"
	"testing"
)

func TestCurrentIncludesSafeDefaultsAndRuntime(t *testing.T) {
	info := Current()
	if info.Version == "" || info.Commit == "" || info.BuildTime == "" || !strings.HasPrefix(info.GoVersion, "go") {
		t.Fatalf("info=%#v", info)
	}
}

package rbac

import (
	"context"
	"sort"
	"strings"
	"testing"
)

func FuzzNormalizeValuesKeepsAuthorizationInvariants(f *testing.F) {
	// Seed 不只放“正常”输入，还要放空值、重复、通配符和大小写。
	// go test 会先把所有 seed 当普通用例执行；-fuzz 才会继续生成新输入。
	f.Add("test,prod,test")
	f.Add(" *,prod ")
	f.Add("TEST,, staging ")
	f.Add("")

	f.Fuzz(func(t *testing.T, raw string) {
		// 避免一个超大 fuzz 样本在教学机上制造无意义的内存压力。
		if len(raw) > 16*1024 {
			t.Skip()
		}
		got := normalizeValues(strings.Split(raw, ","))
		if len(got) == 1 && got[0] == "*" {
			return
		}
		if !sort.StringsAreSorted(got) {
			t.Fatalf("result is not sorted: %#v", got)
		}
		seen := make(map[string]struct{}, len(got))
		for _, value := range got {
			if value == "" || value != strings.ToLower(strings.TrimSpace(value)) || len(value) > 128 {
				t.Fatalf("invalid normalized value %q from %q", value, raw)
			}
			if value == "*" {
				t.Fatalf("wildcard must be the only result: %#v", got)
			}
			if _, exists := seen[value]; exists {
				t.Fatalf("duplicate value %q in %#v", value, got)
			}
			seen[value] = struct{}{}
		}
	})
}

func BenchmarkDecisionWithEnvironmentScope(b *testing.B) {
	service := NewService(&fakeRepository{
		codes:  []string{"node:read", "pipeline:read", "pipeline:run"},
		scopes: []string{"staging", "prod", "test", "test"},
	})
	ctx := context.Background()
	b.ReportAllocs()
	// Go 1.24+ 的 B.Loop 会管理计时边界，并阻止循环内结果被编译器整体消除。
	for b.Loop() {
		decision, err := service.Decide(ctx, 2, "pipeline:read", "environment")
		if err != nil || !decision.Allowed {
			b.Fatalf("decision=%#v error=%v", decision, err)
		}
	}
}

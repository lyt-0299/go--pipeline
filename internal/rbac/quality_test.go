package rbac

import (
	"context"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func FuzzNormalizeValuesKeepsAuthorizationInvariants(f *testing.F) {
	f.Add("test,prod,test")
	f.Add(" *,prod ")
	f.Add("TEST,, staging ")
	f.Add("")
	f.Add(strings.Repeat("x", 129) + ",prod")

	f.Fuzz(func(t *testing.T, raw string) {
		// This is a harness resource bound, not an API body-size policy.
		if len(raw) > 16<<10 {
			t.Skip()
		}
		input := strings.Split(raw, ",")
		before := append([]string(nil), input...)
		got := normalizeValues(input)
		if !reflect.DeepEqual(input, before) {
			t.Fatalf("normalizeValues mutated input: before=%#v after=%#v", before, input)
		}
		want := referenceNormalizeValues(input)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("normalizeValues(%q)=%#v want=%#v", raw, got, want)
		}
		if again := normalizeValues(got); !reflect.DeepEqual(got, again) {
			t.Fatalf("normalization is not idempotent: first=%#v again=%#v", got, again)
		}
	})
}

// referenceNormalizeValues is an independent test oracle: it does not call the
// production helper and therefore catches an implementation that always returns empty.
func referenceNormalizeValues(values []string) []string {
	set := make(map[string]bool, len(values))
	for _, raw := range values {
		value := strings.ToLower(strings.TrimSpace(raw))
		if value == "*" {
			return []string{"*"}
		}
		if value != "" && len(value) <= 128 {
			set[value] = true
		}
	}
	result := make([]string, 0, len(set))
	for value := range set {
		result = append(result, value)
	}
	sort.Strings(result)
	return result
}

func BenchmarkDecisionWithEnvironmentScope(b *testing.B) {
	service := NewService(&fakeRepository{
		codes:  []string{"node:read", "pipeline:read", "pipeline:run"},
		scopes: []string{"staging", "prod", "test", "test"},
	})
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		decision, err := service.Decide(ctx, 2, "pipeline:read", "environment")
		if err != nil || !decision.Allowed || len(decision.Scope) != 3 {
			b.Fatalf("decision=%#v error=%v", decision, err)
		}
	}
}

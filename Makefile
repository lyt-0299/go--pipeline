.PHONY: run test test-race vet fmt fmt-check fuzz bench check quality

run:
	go run ./cmd/server

test:
	go test ./...

test-race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './vendor/*')

fmt-check:
	@files="$$(gofmt -l $$(find . -name '*.go' -not -path './vendor/*'))"; \
		test -z "$$files" || (printf '%s\n' "$$files" 'gofmt is required' && exit 1)

fuzz:
	go test -run '^$$' -fuzz FuzzNormalizeValuesKeepsAuthorizationInvariants -fuzztime 5s ./internal/rbac

bench:
	go test -run '^$$' -bench BenchmarkDecisionWithEnvironmentScope -benchmem ./internal/rbac

check: fmt-check vet test-race

quality: fmt-check test vet test-race

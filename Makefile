VERSION ?= dev
COMMIT := $(shell git rev-parse HEAD 2>/dev/null || echo unknown)
BUILD_TIME := $(shell date -u '+%Y-%m-%dT%H:%M:%SZ')
LDFLAGS := -s -w -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.Version=$(VERSION) -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.Commit=$(COMMIT) -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.BuildTime=$(BUILD_TIME)

.PHONY: run migrate doctor build test test-race vet fmt fmt-check fuzz bench check quality delivery

run:
	go run ./cmd/server

migrate:
	go run ./cmd/migrate

doctor:
	go run ./cmd/doctor

build:
	mkdir -p bin
	CGO_ENABLED=1 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/go-pipeline ./cmd/server
	CGO_ENABLED=1 go build -trimpath -o bin/go-pipeline-doctor ./cmd/doctor
	CGO_ENABLED=1 go build -trimpath -o bin/go-pipeline-migrate ./cmd/migrate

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

delivery: quality build

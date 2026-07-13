.PHONY: run build doctor proto test test-race vet fmt check bench fuzz

VERSION ?= dev
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILD_TIME ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS = -s -w \
	-X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.Version=$(VERSION) \
	-X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.Commit=$(COMMIT) \
	-X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.BuildTime=$(BUILD_TIME)

run:
	go run ./cmd/server

build:
	mkdir -p bin
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/pipeline-server ./cmd/server
	go build -trimpath -o bin/pipeline-doctor ./cmd/doctor
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/pipeline-agent ./cmd/agent

# 生成代码已提交到 gen/；修改 proto 后需先安装 buf、protoc-gen-go 和 protoc-gen-go-grpc。
proto:
	buf lint
	buf generate

doctor:
	go run ./cmd/doctor

test:
	go test ./...

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './vendor/*')

check:
	$(MAKE) vet
	$(MAKE) test-race
	@if command -v buf >/dev/null 2>&1; then buf lint; else echo 'buf not installed; generated-code lint skipped'; fi

vet:
	go vet ./...

test-race:
	go test -race ./...

# benchmark 默认不跟普通 go test 一起跑，否则 CI 耗时和结果波动会更大。
bench:
	go test -run '^$$' -bench . -benchmem ./internal/rbac

# 课堂默认 fuzz 5 秒；发现的失败样本会进入 testdata/fuzz，应保留作为回归用例。
fuzz:
	go test -run '^$$' -fuzz FuzzNormalizeValues -fuzztime 5s ./internal/rbac

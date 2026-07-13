.PHONY: run test test-race vet fmt check bench fuzz

run:
	go run ./cmd/server

test:
	go test ./...

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './vendor/*')

check:
	$(MAKE) vet
	$(MAKE) test-race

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

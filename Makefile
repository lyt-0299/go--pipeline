.PHONY: run test fmt check

run:
	go run ./cmd/server

test:
	go test ./...

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './vendor/*')

check:
	go vet ./...
	go test -race ./...

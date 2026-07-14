# syntax=docker/dockerfile:1
FROM golang:1.26-alpine AS builder

RUN apk add --no-cache build-base
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .

ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_TIME=unknown
RUN CGO_ENABLED=1 go build -trimpath \
  -ldflags="-s -w \
  -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.Version=${VERSION} \
  -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.Commit=${COMMIT} \
  -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.BuildTime=${BUILD_TIME}" \
  -o /out/go-pipeline ./cmd/server \
  && CGO_ENABLED=1 go build -trimpath -o /out/go-pipeline-doctor ./cmd/doctor \
  && CGO_ENABLED=1 go build -trimpath -o /out/go-pipeline-migrate ./cmd/migrate

FROM alpine:3.22
RUN apk add --no-cache ca-certificates tzdata \
  && addgroup -S pipeline && adduser -S -G pipeline pipeline \
  && mkdir -p /app/data && chown -R pipeline:pipeline /app
WORKDIR /app
COPY --from=builder /out/go-pipeline /usr/local/bin/go-pipeline
COPY --from=builder /out/go-pipeline-doctor /usr/local/bin/go-pipeline-doctor
COPY --from=builder /out/go-pipeline-migrate /usr/local/bin/go-pipeline-migrate

USER pipeline
EXPOSE 8090
VOLUME ["/app/data"]
HEALTHCHECK --interval=15s --timeout=3s --retries=3 \
  CMD wget -q -O - http://127.0.0.1:8090/readyz || exit 1
ENTRYPOINT ["/usr/local/bin/go-pipeline"]

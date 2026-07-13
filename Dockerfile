# syntax=docker/dockerfile:1
FROM golang:1.26-alpine AS build
WORKDIR /src
RUN apk add --no-cache build-base git
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_TIME=unknown
RUN CGO_ENABLED=1 go build -trimpath \
    -ldflags "-s -w -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.Version=${VERSION} -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.Commit=${COMMIT} -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.BuildTime=${BUILD_TIME}" \
    -o /out/pipeline-server ./cmd/server && \
    CGO_ENABLED=1 go build -trimpath -o /out/pipeline-doctor ./cmd/doctor && \
    CGO_ENABLED=1 go build -trimpath \
    -ldflags "-s -w -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.Version=${VERSION} -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.Commit=${COMMIT} -X gitee.com/nanchu7653072/go--pipeline/internal/buildinfo.BuildTime=${BUILD_TIME}" \
    -o /out/pipeline-agent ./cmd/agent

FROM alpine:3.23
RUN apk add --no-cache ca-certificates tzdata && \
    addgroup -S -g 10001 pipeline && \
    adduser -S -D -H -u 10001 -G pipeline pipeline && \
    mkdir -p /app/data && chown -R pipeline:pipeline /app
WORKDIR /app
COPY --from=build /out/pipeline-server /usr/local/bin/pipeline-server
COPY --from=build /out/pipeline-doctor /usr/local/bin/pipeline-doctor
COPY --from=build /out/pipeline-agent /usr/local/bin/pipeline-agent
USER 10001:10001
EXPOSE 8090
ENV PIPELINE_ADDR=:8090 PIPELINE_DB_DSN=/app/data/pipeline.db PIPELINE_LOG_LEVEL=info
VOLUME ["/app/data"]
ENTRYPOINT ["/usr/local/bin/pipeline-server"]

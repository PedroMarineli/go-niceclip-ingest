# Multi-stage Dockerfile para go-niceclip-ingest
FROM golang:1.27-alpine AS builder

WORKDIR /workspace
COPY go-niceclip-pkg ./go-niceclip-pkg
COPY go-niceclip-ingest ./go-niceclip-ingest

WORKDIR /workspace/go-niceclip-ingest
RUN go test ./... -v
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/go-niceclip-ingest ./cmd/ingest

FROM alpine:3.25
RUN apk upgrade --no-cache && \
    apk add --no-cache ffmpeg python3 py3-pip nodejs ca-certificates tzdata && \
    pip3 install --break-system-packages --no-cache-dir yt-dlp && \
    addgroup -g 10001 -S niceclip && \
    adduser -u 10001 -S niceclip -G niceclip
WORKDIR /app
COPY --from=builder --chown=niceclip:niceclip /out/go-niceclip-ingest /app/go-niceclip-ingest
RUN mkdir -p /app/data && chown -R niceclip:niceclip /app

USER niceclip
ENTRYPOINT ["/app/go-niceclip-ingest"]


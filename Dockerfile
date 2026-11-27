# One Dockerfile for every service: docker build --build-arg SERVICE=order .
FROM golang:1.25.14-alpine3.23 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG SERVICE
ARG VERSION=dev
RUN test -n "$SERVICE" && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/app ./cmd/${SERVICE}

FROM alpine:3.23.8
RUN adduser -D -H -u 10001 app
USER app
COPY --from=build /out/app /app
# Exec form: the Go binary is PID 1 and receives SIGTERM, so it can flush spans.
ENTRYPOINT ["/app"]

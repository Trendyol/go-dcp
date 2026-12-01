# Build from repository root: docker build -f examples/grafana/Dockerfile .
FROM golang:1.24.5-alpine AS builder

WORKDIR /project

COPY . .

WORKDIR /project/examples/grafana

RUN go mod download
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o example main.go

FROM alpine:3.21

WORKDIR /app

RUN apk --no-cache add ca-certificates

COPY --from=builder --chmod=0555 /project/examples/grafana/example ./example
COPY --from=builder --chmod=0444 /project/examples/grafana/config.yml ./config.yml

USER 65532:65532

ENTRYPOINT ["./example"]

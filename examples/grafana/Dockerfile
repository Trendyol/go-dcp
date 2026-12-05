# Build from repository root: docker build -f examples/grafana/Dockerfile .
FROM golang:1.24.5-alpine@sha256:daae04ebad0c21149979cd8e9db38f565ecefd8547cf4a591240dc1972cf1399 AS builder

WORKDIR /project

COPY . .

WORKDIR /project/examples/grafana

RUN go mod download
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o example main.go

FROM alpine:3.21@sha256:bc21487101ae47172509130ee1092cc273a831968d64b617776d1f69c81e42ab

WORKDIR /app

RUN apk --no-cache add ca-certificates

COPY --from=builder --chmod=0555 /project/examples/grafana/example ./example
COPY --from=builder --chmod=0444 /project/examples/grafana/config.yml ./config.yml

USER 65532:65532

ENTRYPOINT ["./example"]

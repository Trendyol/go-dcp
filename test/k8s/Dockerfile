FROM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS builder

WORKDIR /project

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /ha-node ./test/k8s/cmd/ha-node && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /cb-node ./test/k8s/cmd/cb-node

FROM alpine:3.25@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc

WORKDIR /app
RUN apk --no-cache add ca-certificates
COPY --from=builder --chmod=0555 /ha-node ./ha-node
COPY --from=builder --chmod=0555 /cb-node ./cb-node

USER 65532:65532
ENTRYPOINT ["./ha-node"]

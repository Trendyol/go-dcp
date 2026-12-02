FROM golang:1.26.11-alpine AS builder

WORKDIR /project

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /ha-node ./test/k8s/cmd/ha-node && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /cb-node ./test/k8s/cmd/cb-node

FROM alpine:3.24

WORKDIR /app
RUN apk --no-cache add ca-certificates
COPY --from=builder --chmod=0555 /ha-node ./ha-node
COPY --from=builder --chmod=0555 /cb-node ./cb-node

USER 65532:65532
ENTRYPOINT ["./ha-node"]

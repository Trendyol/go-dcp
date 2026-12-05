FROM golang:1.26.11-alpine@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab AS builder

WORKDIR /project

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /ha-node ./test/k8s/cmd/ha-node && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /cb-node ./test/k8s/cmd/cb-node

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

WORKDIR /app
RUN apk --no-cache add ca-certificates
COPY --from=builder --chmod=0555 /ha-node ./ha-node
COPY --from=builder --chmod=0555 /cb-node ./cb-node

USER 65532:65532
ENTRYPOINT ["./ha-node"]

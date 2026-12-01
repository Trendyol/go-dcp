FROM golang:1.26.11-alpine AS builder

WORKDIR /project

COPY . .

WORKDIR /project/examples/simple

RUN go mod download
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o dcp main.go

FROM alpine:3.24

WORKDIR /app

RUN apk --no-cache add ca-certificates

COPY --from=builder --chmod=0555 /project/examples/simple/dcp ./dcp

USER 65532:65532

ENTRYPOINT ["./dcp"]

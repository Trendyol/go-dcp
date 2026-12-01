.PHONY: default test

default: init

init:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.3.0
	go install golang.org/x/tools/go/analysis/passes/fieldalignment/cmd/fieldalignment@v0.35.0

clean:
	rm -rf ./build

linter:
	fieldalignment -fix ./...
	golangci-lint run -c .golangci.yml --timeout=5m -v --fix

lint:
	golangci-lint run -c .golangci.yml --timeout=5m -v

test:
	go test -race ./...

coverage:
	go test -race -covermode=atomic -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out
	go tool cover -html=coverage.out -o coverage.html

race:
	CB_VERSION=7.6.5 go test ./... -race .

tidy:
	go mod tidy
	cd examples/simple && go mod tidy && cd ../..
	cd examples/multi && go mod tidy && cd ../..
	cd examples/typed && go mod tidy && cd ../..
	cd examples/grafana && go mod tidy && cd ../..
	cd test/integration && go mod tidy && cd ../..
	cd test/compatibility/go-dcp-redis && go mod tidy && cd ../../..

create-cluster:
	bash scripts/create_cluster.sh --version $(version) $(if $(hosts_path),--hosts-path $(hosts_path),)

delete-cluster:
	bash scripts/delete_cluster.sh

docker-build:
	docker build --progress=plain -t docker.io/trendyoltech/dcp .
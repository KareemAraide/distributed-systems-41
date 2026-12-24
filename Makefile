# Part III build. Requires: Go >= 1.26, protoc (https://protobuf.dev/installation/).
MODULE := github.com/KareemAraide/distributed-systems-41
CORS ?=           # e.g. make run CORS='*'  (only for the API-tool containers on :8090-:8092)
export PATH := $(shell go env GOPATH)/bin:$(PATH)

.PHONY: setup gen gen-rest gen-proto build test run run2 demo check tools-up tools-down clean

# One-time: install the code generators already pinned in go.mod.
setup:
	@command -v protoc >/dev/null || { echo "protoc not found. Install it: https://protobuf.dev/installation/ (macOS: brew install protobuf)"; exit 1; }
	go install tool

gen: gen-rest gen-proto

# Generate HTTP models, routing and the strict handler interface.
gen-rest:
	mkdir -p gen/rest
	go tool oapi-codegen -config api/oapi-codegen.yaml api/openapi.yaml

# Generate protobuf messages and gRPC bindings.
gen-proto:
	@command -v protoc >/dev/null || { echo "protoc not found. Install it: https://protobuf.dev/installation/ (macOS: brew install protobuf)"; exit 1; }
	protoc -I proto \
	  --go_out=. --go_opt=module=$(MODULE) \
	  --go-grpc_out=. --go-grpc_opt=module=$(MODULE) \
	  $(sort $(wildcard proto/*/v1/*.proto))

build: gen
	go mod tidy
	go vet ./...
	go build -o bin/server ./cmd/server
	go build -o bin/smrctl ./cmd/smrctl
	go build -o bin/sequencer ./cmd/sequencer

test: gen
	go test -race ./...

run: build
	./bin/server -id n1 -http :8080 -grpc :50051 -snapshot etc/sample-snapshot.txtpb -cors-origin '$(CORS)'

# Second node whose REST API forwards every call to n1 over gRPC.
run2:
	./bin/server -id n2 -http :8081 -grpc :50052 -target localhost:50051

demo:
	./etc/demo.sh

# Build, run race tests and exercise the service across processes.
check:
	./etc/check.sh

# Optional: self-hosted Swagger Editor (:8090), Swagger UI (:8091), Scalar (:8092).
TOOLS := docker compose -f docker/api-tools.compose.yaml
tools-up:
	$(TOOLS) up -d
	@echo "swagger editor: http://localhost:8090  swagger ui: http://localhost:8091  scalar: http://localhost:8092"

tools-down:
	$(TOOLS) down

clean:
	rm -rf gen bin

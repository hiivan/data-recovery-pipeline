# Makefile for data-recovery-pipeline
# Each target is declared .PHONY so Make always runs the recipe even if a file
# with the same name exists in the directory.

.PHONY: all proto build test run

# Default target: build the server binary.
all: build

# proto: regenerates Go source files from the Protocol Buffers schema.
# protoc reads proto/recovery/v1/recovery.proto and writes two output files
# into api/grpc/pb/:
#   - recovery.pb.go        (message types)
#   - recovery_grpc.pb.go   (service/client stubs)
#
# paths=source_relative tells protoc to mirror the proto directory tree under
# the --go_out root. After generation the files are moved into api/grpc/pb/ so
# that the Go import path matches the go_package declared in the .proto file
# (github.com/ivanang/data-recovery-pipeline/api/grpc/pb).
#
# Prerequisites:
#   protoc        — brew install protobuf
#   protoc-gen-go — go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
#   protoc-gen-go-grpc — go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
# Ensure $(go env GOPATH)/bin is on your PATH after installing the plugins.
#
# TODO: document these prerequisites in README.md once that task is implemented.
proto:
	@command -v protoc >/dev/null 2>&1 || { \
	  echo "ERROR: protoc is not installed."; \
	  echo "  Install it with: brew install protobuf"; \
	  exit 1; \
	}
	@command -v protoc-gen-go >/dev/null 2>&1 || { \
	  echo "ERROR: protoc-gen-go plugin not found."; \
	  echo "  Install it with: go install google.golang.org/protobuf/cmd/protoc-gen-go@latest"; \
	  echo "  Then add \$$(go env GOPATH)/bin to your PATH."; \
	  exit 1; \
	}
	@command -v protoc-gen-go-grpc >/dev/null 2>&1 || { \
	  echo "ERROR: protoc-gen-go-grpc plugin not found."; \
	  echo "  Install it with: go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest"; \
	  echo "  Then add \$$(go env GOPATH)/bin to your PATH."; \
	  exit 1; \
	}
	protoc \
	  --go_out=. --go_opt=paths=source_relative \
	  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	  proto/recovery/v1/recovery.proto
	@# Move the generated files into api/grpc/pb/ so the Go import path
	@# (github.com/ivanang/data-recovery-pipeline/api/grpc/pb) matches the
	@# physical location within the module. With paths=source_relative protoc
	@# places the output alongside the .proto file; we relocate it here.
	mkdir -p api/grpc/pb
	mv proto/recovery/v1/recovery.pb.go api/grpc/pb/recovery.pb.go
	mv proto/recovery/v1/recovery_grpc.pb.go api/grpc/pb/recovery_grpc.pb.go

# build: compiles the server binary from cmd/server/main.go and writes the
# output to bin/server. Run this before ./bin/server or use `make run`.
build:
	go build -o bin/server ./cmd/server

# test: runs all tests in the module with the race detector enabled.
# The race detector instruments memory accesses at runtime and reports data
# races — concurrent reads/writes without proper synchronisation.
test:
	go test ./... -race

# run: builds the server binary first, then executes it.
# Separating build and run ensures you always run the latest compiled code.
run: build
	./bin/server

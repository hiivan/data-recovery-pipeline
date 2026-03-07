# data-recovery-pipeline — Project Spec

## Overview

Build a high-performance **Automated Data Recovery & Risk Metrics Pipeline** in Golang. The system identifies gaps or corrupted entries in time-series financial data stored in InfluxDB, applies configurable repair algorithms to patch those gaps, and then re-computes downstream risk metrics (e.g., volatility, VaR) on the cleaned dataset. All functionality is exposed over gRPC for low-latency integration with other microservices.

This is primarily an **educational project** for a junior engineer preparing for an internship. The codebase is intentionally structured to serve as a learning reference: every design pattern, concurrency primitive, and architectural decision must be explained in comments so that a beginner can read the code and understand not just *what* it does but *why* it is written that way.

## Goals

1. Build idiomatic, production-quality Go that demonstrates concurrency patterns, interfaces, and module layout.
2. Implement InfluxDB read/write integration using the official Go client (`influxdb-client-go`).
3. Design a **pluggable repair algorithm framework** — users choose an algorithm (linear interpolation, mean substitution, forward-fill) at runtime without changing core code.
4. Implement a **risk metrics engine** that recalculates volatility (rolling standard deviation), and Value at Risk (VaR, historical simulation) on patched data.
5. Expose all operations via a gRPC API with a well-defined Protocol Buffers schema.
6. Write unit tests for business logic (gap detection, interpolation, metrics calculation) to demonstrate Go testing patterns.

## Requirements

### Architecture

The project follows a **clean architecture / layered microservice** pattern:

```
data-recovery-pipeline/
├── cmd/
│   └── server/
│       └── main.go              # Entry point: wires dependencies, starts gRPC server
├── internal/
│   ├── fetcher/                 # Layer 1: data extraction from InfluxDB
│   │   ├── fetcher.go           # Fetcher interface + InfluxDB implementation
│   │   └── fetcher_test.go
│   ├── detector/                # Layer 2: gap and corruption detection
│   │   ├── detector.go          # Gap detection logic
│   │   └── detector_test.go
│   ├── repair/                  # Layer 3: pluggable repair algorithms
│   │   ├── algorithm.go         # Algorithm interface
│   │   ├── linear.go            # Linear interpolation
│   │   ├── mean.go              # Mean substitution
│   │   ├── forwardfill.go       # Forward-fill
│   │   └── repair_test.go
│   ├── metrics/                 # Layer 4: risk metrics engine
│   │   ├── engine.go            # Metrics calculation (volatility, VaR)
│   │   └── engine_test.go
│   └── pipeline/                # Orchestrator: ties all layers together
│       └── pipeline.go
├── proto/
│   └── recovery/
│       └── v1/
│           └── recovery.proto   # gRPC service + message definitions
├── api/
│   └── grpc/
│       └── server.go            # gRPC server implementation (calls pipeline)
├── config/
│   └── config.go                # Config struct loaded from env vars
├── go.mod
├── go.sum
├── Makefile                     # targets: proto, build, test, run
└── README.md                    # Setup instructions, architecture diagram
```

### Language & Module

- Go 1.26 (already initialised as `github.com/ivanang/data-recovery-pipeline`).
- Use Go modules; all dependencies must be added to `go.mod` via `go get`.

### Data Model

Define a central `DataPoint` struct in `internal/fetcher/fetcher.go`:
```go
type DataPoint struct {
    Timestamp time.Time
    Value     float64
    Tags      map[string]string  // e.g., {"asset": "BTC", "metric": "price"}
    IsGap     bool               // set true by detector when value is missing
}
```

When `DetectAnomalies` marks a point as a gap (`IsGap: true`), its original `Value` is **preserved** on the struct so that repair algorithms can optionally reference it. For structural placeholder points inserted by `DetectGaps`, `Value` defaults to `0.0`.

### Layer 1 — Fetcher (`internal/fetcher/`)

- Define a `Fetcher` interface:
  ```go
  type Fetcher interface {
      Fetch(ctx context.Context, bucket, measurement string, start, end time.Time) ([]DataPoint, error)
  }
  ```
- Implement `InfluxFetcher` using `github.com/influxdata/influxdb-client-go/v2`.
- Implement `MockFetcher` (exported from the package) that returns deterministic synthetic data — this lets tests run without a live InfluxDB.
- InfluxDB connection parameters (URL, Token, Org) are read from `config.Config`.
- Include a `FetchStream` method on `InfluxFetcher` returning `(<-chan DataPoint, <-chan error)` using a background goroutine for high-throughput streaming. Errors encountered mid-stream are sent on the error channel and the data channel is then closed. The caller selects over both channels. Include a `// NOTE:` comment explaining why a separate error channel is used instead of closing silently (visibility, testability).

### Layer 2 — Detector (`internal/detector/`)

- `DetectGaps(points []DataPoint, expectedInterval time.Duration) []DataPoint`: scans the sorted time series and inserts placeholder `DataPoint{IsGap: true}` entries wherever the gap between consecutive timestamps exceeds `expectedInterval`. When a gap spans multiple intervals, insert **one placeholder per missing interval** (e.g., a 10-minute gap with a 1-minute `expectedInterval` produces 9 placeholders, each spaced 1 minute apart). This keeps the time series at a uniform cadence and makes the gaps visible to repair algorithms.
- `DetectAnomalies(points []DataPoint, zScoreThreshold float64) []DataPoint`: marks points as gaps if their value deviates more than `zScoreThreshold` standard deviations from the rolling mean (window size 20). For the first 19 points where fewer than 20 values are available, use a **shrinking window** (compute the mean and std-dev over however many points are available so far). This ensures every point in the series is evaluated rather than silently skipping early entries.
- Write unit tests covering: no gaps, single gap, multiple consecutive gaps, anomaly detection.

### Layer 3 — Repair Algorithms (`internal/repair/`)

Define the `Algorithm` interface:
```go
type Algorithm interface {
    Name() string
    Repair(points []DataPoint) ([]DataPoint, error)
}
```

Implement three algorithms:

1. **`LinearInterpolation`**: for each gap, compute values by linear interpolation between the last known value before the gap and the first known value after. If a gap appears at the very beginning or end of the series (no known value on one side), leave those gap points as-is — they cannot be interpolated without an anchor on both sides.
2. **`MeanSubstitution`**: replace each gap value with the mean of all non-gap values in the series.
3. **`ForwardFill`**: copy the last observed value forward into each gap.

A **`Registry`** (map keyed by algorithm name string) allows runtime selection:
```go
type Registry struct { ... }
func (r *Registry) Register(a Algorithm)
func (r *Registry) Get(name string) (Algorithm, error)
```

Write table-driven unit tests for each algorithm.

### Layer 4 — Metrics Engine (`internal/metrics/`)

```go
type Engine struct{}

// RollingVolatility computes annualised rolling standard deviation.
// windowSize is number of data points per window.
// Annualisation uses the 252 trading-day convention: multiply the rolling
// standard deviation by sqrt(252).
// Returns []DataPoint with the volatility value stored in DataPoint.Value
// at each window's final timestamp. DataPoint is reused here (rather than
// a separate MetricPoint struct) to keep internal package dependencies simple.
func (e *Engine) RollingVolatility(points []DataPoint, windowSize int) []DataPoint

// HistoricalVaR computes Value at Risk using historical simulation.
// confidenceLevel e.g. 0.95 for 95% VaR.
func (e *Engine) HistoricalVaR(points []DataPoint, confidenceLevel float64) (float64, error)
```

The VaR confidence level is **always fixed at 95%** when called from the pipeline and exposed via the `var_95` field in `RunPipelineResponse`. The `z_score_threshold` field in `RunPipelineRequest` controls anomaly detection only, not VaR confidence.

Include a comment block above each function explaining the financial concept.

### Layer 5 — Pipeline Orchestrator (`internal/pipeline/`)

```go
type Pipeline struct {
    Fetcher   fetcher.Fetcher
    Algorithm repair.Algorithm
    Engine    metrics.Engine
}

type RunConfig struct {
    Bucket           string
    Measurement      string
    Start, End       time.Time
    ExpectedInterval time.Duration
    ZScoreThreshold  float64
}

type Result struct {
    Original   []fetcher.DataPoint
    Patched    []fetcher.DataPoint
    Volatility []fetcher.DataPoint
    VaR        float64
}

func (p *Pipeline) Run(ctx context.Context, cfg RunConfig) (*Result, error)
```

`Run` orchestrates steps in this fixed order:
1. **Fetch** raw data from the fetcher.
2. **DetectGaps** on the raw data (inserts placeholder points for missing intervals).
3. **DetectAnomalies** on the output of DetectGaps (so structural placeholders are already present when anomalies are scanned).
4. **Repair** using the chosen algorithm.
5. **Recalculate metrics** (RollingVolatility then HistoricalVaR) on the patched data.

### gRPC API

**`proto/recovery/v1/recovery.proto`**:

```proto
syntax = "proto3";
package recovery.v1;
option go_package = "github.com/ivanang/data-recovery-pipeline/api/grpc/pb";

import "google/protobuf/timestamp.proto";

service RecoveryService {
    rpc RunPipeline(RunPipelineRequest) returns (RunPipelineResponse);
    rpc ListAlgorithms(ListAlgorithmsRequest) returns (ListAlgorithmsResponse);
    rpc GetHealth(HealthRequest) returns (HealthResponse);
}

message RunPipelineRequest {
    string bucket = 1;
    string measurement = 2;
    google.protobuf.Timestamp start_time = 3;
    google.protobuf.Timestamp end_time = 4;
    int64 expected_interval_seconds = 5;
    string algorithm_name = 6;
    double z_score_threshold = 7;
}

message RunPipelineResponse {
    int32 original_point_count = 1;
    int32 gap_count = 2;          // combined total of all DataPoints with IsGap=true after both DetectGaps and DetectAnomalies have run
    int32 patched_point_count = 3;
    double var_95 = 4;
    repeated MetricPoint volatility_series = 5;
}

message MetricPoint {
    google.protobuf.Timestamp timestamp = 1;
    double value = 2;
}

message ListAlgorithmsRequest {}
message ListAlgorithmsResponse { repeated string algorithm_names = 1; }

message HealthRequest {}
message HealthResponse { string status = 1; }
```

Generate Go code with `protoc` + `protoc-gen-go` + `protoc-gen-go-grpc` (`make proto` target).

The gRPC server (`api/grpc/server.go`) implements all three RPC methods by delegating to `pipeline.Pipeline` and `repair.Registry`.

### Configuration (`config/config.go`)

```go
type Config struct {
    InfluxURL   string // env: INFLUX_URL,   default: "http://localhost:8086"
    InfluxToken string // env: INFLUX_TOKEN, default: ""
    InfluxOrg   string // env: INFLUX_ORG,  default: "myorg"
    GRPCPort    int    // env: GRPC_PORT,   default: 8080
}
func Load() (*Config, error)
```

### Makefile

Targets:
- `make proto` — runs `protoc` to regenerate Go files from `.proto`
- `make build` — compiles the server binary to `bin/server`
- `make test` — runs `go test ./... -race`
- `make run` — builds and runs the server

### README.md

Include:
1. Project overview + ASCII architecture diagram.
2. Prerequisites (Go 1.26, InfluxDB, protoc).
3. How to run (with and without a live InfluxDB).
4. How to call gRPC endpoints (using `grpcurl` examples).
5. How to add a new repair algorithm (explains the plugin pattern).

## Out of Scope

- Writing back patched data to InfluxDB (leave as a `// TODO: internship-exercise` comment).
- Authentication/TLS on the gRPC server (plain text only for this version).
- A UI or dashboard.
- Deployment infrastructure (Docker, Kubernetes).

## Technical Notes

### Educational Requirements (CRITICAL)

**This is a learning project for a junior engineer.** The implementing agent MUST:

- Add Go doc comment blocks (`// FunctionName ...`) above every exported type and function.
- For each significant architectural decision, include a `// NOTE:` comment explaining the rationale in terms a junior engineer can understand. Examples:
  - Why use an interface for Fetcher? (testability, swappability)
  - Why use a channel for FetchStream? (backpressure, memory efficiency)
  - Why register algorithms in a Registry instead of a switch statement? (open/closed principle)
- Use `// TODO: internship-exercise —` comments at 4–5 places where the learner can extend the system (e.g., "add a new algorithm", "implement InfluxDB write-back", "add streaming gRPC response").
- Prefer explicit, readable code over clever one-liners.
- Each package's first file must have a `// Package <name> ...` doc comment explaining what the package does and how it fits into the overall architecture.
- Table-driven tests must include a comment explaining the pattern.

### Key Dependencies

```
github.com/influxdata/influxdb-client-go/v2   # InfluxDB client
google.golang.org/grpc                          # gRPC runtime
google.golang.org/protobuf                      # protobuf runtime
github.com/joho/godotenv                        # optional .env file loading
```

All dependencies must be added via `go get` so they appear in `go.mod` and `go.sum`.

### Constraints

- **No live InfluxDB required to build or test**: MockFetcher ensures all unit tests pass without external infrastructure.
- `go test ./... -race` must pass with zero failures.
- The gRPC server must start cleanly on `GRPC_PORT` (default 8080).
- The generated proto files (`*.pb.go`, `*_grpc.pb.go`) must be committed to the repo.
- Do NOT use any `replace` directives in `go.mod` — all dependencies must be real published packages.

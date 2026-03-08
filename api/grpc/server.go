// Package grpc implements the gRPC server for the data-recovery pipeline.
//
// This package is the outermost layer of the service. It translates between
// the wire format (protobuf messages) and the internal domain types used by
// the pipeline and repair packages.
//
// NOTE: Why separate the gRPC server from the pipeline logic?
//
// The gRPC server is an I/O concern (serialisation, network, error codes).
// The pipeline is a business logic concern (data processing). Keeping them in
// separate packages means you can test the pipeline thoroughly without starting
// a gRPC server, and you can swap the transport layer (e.g. add an HTTP/REST
// handler) without touching any business logic.
package grpc

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/ivanang/data-recovery-pipeline/api/grpc/pb"
	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
	"github.com/ivanang/data-recovery-pipeline/internal/pipeline"
	"github.com/ivanang/data-recovery-pipeline/internal/repair"
)

// Server implements the pb.RecoveryServiceServer interface generated from
// recovery.proto. It delegates all business logic to the Pipeline and Registry.
type Server struct {
	pb.UnimplementedRecoveryServiceServer

	// pipeline is the orchestrator that runs the full data-recovery workflow.
	pipeline *pipeline.Pipeline
	// registry maps algorithm names to their implementations.
	// Used by ListAlgorithms and by RunPipeline to select the repair strategy.
	registry *repair.Registry
	// baseFetcher is the fetcher wired into the pipeline at server construction.
	// It is stored separately so RunPipeline can construct a fresh Pipeline with
	// the caller-selected algorithm.
	baseFetcher fetcher.Fetcher
}

// NewServer creates a gRPC Server with the provided dependencies.
// basePipeline is used as a template — its Fetcher and Engine are reused for
// every request, but the Algorithm is replaced with the caller's choice.
func NewServer(basePipeline *pipeline.Pipeline, registry *repair.Registry, f fetcher.Fetcher) *Server {
	return &Server{
		pipeline:    basePipeline,
		registry:    registry,
		baseFetcher: f,
	}
}

// RunPipeline handles the RunPipeline RPC. It:
//  1. Validates the request fields.
//  2. Looks up the requested repair algorithm in the registry.
//  3. Runs the full pipeline.
//  4. Translates the Result to a protobuf response.
func (s *Server) RunPipeline(ctx context.Context, req *pb.RunPipelineRequest) (*pb.RunPipelineResponse, error) {
	// Input validation — return gRPC InvalidArgument for bad requests so that
	// the caller gets an actionable error code rather than a generic Internal error.
	if req.Bucket == "" {
		return nil, status.Error(codes.InvalidArgument, "bucket must not be empty")
	}
	if req.Measurement == "" {
		return nil, status.Error(codes.InvalidArgument, "measurement must not be empty")
	}
	if req.AlgorithmName == "" {
		return nil, status.Error(codes.InvalidArgument, "algorithm_name must not be empty")
	}

	// Look up the requested algorithm.
	alg, err := s.registry.Get(req.AlgorithmName)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "unknown algorithm: %v", err)
	}

	// Convert protobuf Timestamps to time.Time.
	var start, end time.Time
	if req.StartTime != nil {
		start = req.StartTime.AsTime()
	}
	if req.EndTime != nil {
		end = req.EndTime.AsTime()
	}

	// Construct a per-request pipeline with the chosen algorithm.
	// NOTE: Why not mutate s.pipeline.Algorithm?
	//
	// The server handles concurrent requests. Mutating a shared Pipeline field
	// would create a data race. Instead, we build a lightweight new Pipeline
	// struct for each request — it is just a struct with three pointers, so
	// this is cheap.
	p := &pipeline.Pipeline{
		Fetcher:   s.baseFetcher,
		Algorithm: alg,
		Engine:    s.pipeline.Engine,
	}

	cfg := pipeline.RunConfig{
		Bucket:           req.Bucket,
		Measurement:      req.Measurement,
		Start:            start,
		End:              end,
		ExpectedInterval: time.Duration(req.ExpectedIntervalSeconds) * time.Second,
		ZScoreThreshold:  req.ZScoreThreshold,
	}

	result, err := p.Run(ctx, cfg)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "pipeline run failed: %v", err)
	}

	// Count gap points in the post-detection (pre-repair) series — these are
	// points with IsGap=true that the repair algorithm then filled.
	// We measure gaps on the Patched series before repair resets IsGap, but
	// since Run already applied repair, we count gaps indirectly: total points
	// in Patched minus original points.
	gapCount := int32(len(result.Patched)) - int32(len(result.Original))
	if gapCount < 0 {
		gapCount = 0
	}

	// Build the volatility series for the response.
	volSeries := make([]*pb.MetricPoint, len(result.Volatility))
	for i, v := range result.Volatility {
		volSeries[i] = &pb.MetricPoint{
			Timestamp: timestamppb.New(v.Timestamp),
			Value:     v.Value,
		}
	}

	return &pb.RunPipelineResponse{
		OriginalPointCount: int32(len(result.Original)),
		GapCount:           gapCount,
		PatchedPointCount:  int32(len(result.Patched)),
		Var_95:             result.VaR,
		VolatilitySeries:   volSeries,
	}, nil
}

// ListAlgorithms returns the names of all repair algorithms in the registry.
func (s *Server) ListAlgorithms(_ context.Context, _ *pb.ListAlgorithmsRequest) (*pb.ListAlgorithmsResponse, error) {
	return &pb.ListAlgorithmsResponse{
		AlgorithmNames: s.registry.Names(),
	}, nil
}

// GetHealth returns a simple "ok" status to indicate the server is running.
// In production you would also check connectivity to InfluxDB here.
//
// TODO: internship-exercise — extend GetHealth to ping the InfluxDB instance
// and return a degraded status if the database is unreachable.
func (s *Server) GetHealth(_ context.Context, _ *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Status: "ok"}, nil
}

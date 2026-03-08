// Package main is the entry point for the data-recovery-pipeline gRPC server.
//
// main.go is intentionally small. Its only job is to:
//  1. Load configuration from environment variables.
//  2. Construct all dependencies (fetcher, registry, pipeline).
//  3. Start the gRPC server and block until it stops.
//
// NOTE: The pattern of keeping main.go thin and pushing all logic into
// importable packages is idiomatic Go. It makes the library code testable
// (tests import the packages directly) and keeps the binary entry point easy
// to understand at a glance.
package main

import (
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	grpcserver "github.com/ivanang/data-recovery-pipeline/api/grpc"
	pb "github.com/ivanang/data-recovery-pipeline/api/grpc/pb"
	"github.com/ivanang/data-recovery-pipeline/config"
	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
	"github.com/ivanang/data-recovery-pipeline/internal/metrics"
	"github.com/ivanang/data-recovery-pipeline/internal/pipeline"
	"github.com/ivanang/data-recovery-pipeline/internal/repair"
)

func main() {
	// Step 1: Load configuration from environment variables (and optional .env).
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	// Step 2: Construct the data fetcher.
	//
	// NOTE: We use InfluxFetcher when a token is configured. Without one,
	// we fall back to MockFetcher so the server starts successfully even without
	// a live database. This is useful for local development and demos.
	var f fetcher.Fetcher
	if cfg.InfluxToken == "" {
		log.Println("[warn] INFLUX_TOKEN not set — using MockFetcher with synthetic data")
		mockStart := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		f = &fetcher.MockFetcher{
			Points: fetcher.GenerateSyntheticPoints(mockStart, time.Minute, 200, 100.0, 10.0),
		}
	} else {
		f = fetcher.NewInfluxFetcher(cfg.InfluxURL, cfg.InfluxToken, cfg.InfluxOrg)
	}

	// Step 3: Build the repair algorithm registry with all built-in algorithms.
	registry := repair.DefaultRegistry()

	// Step 4: Construct the pipeline.
	// The default algorithm is linear interpolation; the gRPC server overrides
	// this per-request based on the caller's algorithm_name field.
	defaultAlg, _ := registry.Get("linear")
	p := &pipeline.Pipeline{
		Fetcher:   f,
		Algorithm: defaultAlg,
		Engine:    metrics.Engine{},
	}

	// Step 5: Create the gRPC server and register the RecoveryService.
	grpcSrv := grpc.NewServer()
	svc := grpcserver.NewServer(p, registry, f)
	pb.RegisterRecoveryServiceServer(grpcSrv, svc)

	// Step 6: Bind to the configured port and start listening.
	addr := fmt.Sprintf(":%d", cfg.GRPCPort)
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", addr, err)
	}
	log.Printf("gRPC server listening on %s", addr)
	log.Printf("registered algorithms: %v", registry.Names())

	// Step 7: Run the server in a goroutine and wait for a shutdown signal.
	//
	// NOTE: Listening for OS signals (SIGINT, SIGTERM) ensures the server
	// shuts down cleanly when deployed in a container or killed by the OS.
	// Without this, an abrupt kill might leave in-flight requests incomplete.
	errCh := make(chan error, 1)
	go func() {
		if err := grpcSrv.Serve(lis); err != nil {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		log.Printf("received signal %v — shutting down", sig)
		grpcSrv.GracefulStop()
	case err := <-errCh:
		log.Fatalf("server error: %v", err)
	}
}

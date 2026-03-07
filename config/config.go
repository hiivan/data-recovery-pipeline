// Package config centralises all runtime configuration for the data-recovery-pipeline.
// Environment variables are preferred over hard-coded values because they allow the same
// binary to be deployed in different environments (local dev, staging, production) without
// recompilation. Operators simply set the relevant env vars before starting the server.
package config

import (
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

// Config holds all runtime configuration values for the server.
// Each field maps to a specific environment variable; see the inline comments for the
// variable name and the default value used when the variable is not set.
type Config struct {
	InfluxURL   string // env: INFLUX_URL,   default: "http://localhost:8086"
	InfluxToken string // env: INFLUX_TOKEN, default: ""
	InfluxOrg   string // env: INFLUX_ORG,  default: "myorg"
	GRPCPort    int    // env: GRPC_PORT,   default: 8080
}

// Load reads configuration from environment variables, falling back to the listed defaults
// when a variable is not set. It also attempts to load a .env file from the working
// directory via godotenv; if no .env file is found the error is silently ignored so that
// production environments (which rely on real env vars) are not affected.
//
// NOTE: Defaults are hardcoded here rather than requiring the operator to set every variable
// for developer ergonomics. A junior engineer cloning the repo can run the server immediately
// with `go run ./cmd/server` without configuring anything — the defaults point at a local
// InfluxDB instance on the standard port. In production, the operator overrides only the
// variables that differ from the defaults, keeping configuration minimal and explicit.
func Load() (*Config, error) {
	// Attempt to load a .env file. godotenv.Load returns an error if the file does not
	// exist, but we intentionally ignore that error — .env files are optional and only
	// used for local development convenience.
	_ = godotenv.Load()

	grpcPort := 8080
	if portStr := os.Getenv("GRPC_PORT"); portStr != "" {
		if parsed, err := strconv.Atoi(portStr); err == nil {
			grpcPort = parsed
		}
	}

	cfg := &Config{
		InfluxURL:   getEnvOrDefault("INFLUX_URL", "http://localhost:8086"),
		InfluxToken: getEnvOrDefault("INFLUX_TOKEN", ""),
		InfluxOrg:   getEnvOrDefault("INFLUX_ORG", "myorg"),
		GRPCPort:    grpcPort,
	}

	return cfg, nil
}

// getEnvOrDefault returns the value of the environment variable named by key, or
// defaultVal if the variable is not set or is empty.
func getEnvOrDefault(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

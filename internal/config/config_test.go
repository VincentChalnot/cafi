package config

import (
	"os"
	"testing"
)

func TestLoadConfigFromEnv(t *testing.T) {
	// Set environment variables for the test
	os.Setenv("PORT", "60000")
	os.Setenv("DATABASE_URL", "postgres://test:test@localhost:5432/test")
	defer os.Unsetenv("PORT")
	defer os.Unsetenv("DATABASE_URL")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Failed to load config: %v", err)
	}

	if cfg.GRPCAddr != ":60000" {
		t.Errorf("Expected GRPCAddr :60000, got %s", cfg.GRPCAddr)
	}
	if cfg.DatabaseURL != "postgres://test:test@localhost:5432/test" {
		t.Errorf("Expected DatabaseURL postgres://test:test@localhost:5432/test, got %s", cfg.DatabaseURL)
	}
}

func TestLoadConfigDefaultPort(t *testing.T) {
	// Only set DATABASE_URL, PORT should default to 50051
	os.Unsetenv("PORT")
	os.Setenv("DATABASE_URL", "postgres://test:test@localhost:5432/test")
	defer os.Unsetenv("DATABASE_URL")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Failed to load config: %v", err)
	}

	if cfg.GRPCAddr != ":50051" {
		t.Errorf("Expected GRPCAddr :50051, got %s", cfg.GRPCAddr)
	}
}

func TestLoadConfigMissingDatabaseURL(t *testing.T) {
	os.Unsetenv("DATABASE_URL")

	_, err := Load()
	if err == nil {
		t.Fatal("Expected error due to missing DATABASE_URL, got nil")
	}
}

func TestLoadHTTPSettings(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://x")
	t.Setenv("HTTP_PORT", "")
	t.Setenv("HTTP_CORS_ORIGINS", "")
	t.Setenv("CAFI_JWT_SECRET", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddr != ":8080" || len(cfg.CORSOrigins) != 0 || cfg.JWTSecret != "" || cfg.LogLevel != "info" {
		t.Errorf("defaults: %+v", cfg)
	}

	t.Setenv("HTTP_PORT", "9000")
	t.Setenv("HTTP_CORS_ORIGINS", " https://a.example.org , https://b.example.org,, ")
	t.Setenv("CAFI_JWT_SECRET", "s3cret")
	t.Setenv("CAFI_LOG_LEVEL", "debug")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddr != ":9000" || cfg.JWTSecret != "s3cret" || cfg.LogLevel != "debug" ||
		len(cfg.CORSOrigins) != 2 || cfg.CORSOrigins[0] != "https://a.example.org" || cfg.CORSOrigins[1] != "https://b.example.org" {
		t.Errorf("configured: %+v", cfg)
	}
}

func TestTransferSettings(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://test:test@localhost:5432/test")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TransferGroup != 1<<20 || cfg.TransferWindow != 8 || cfg.DownloadReserve != 128<<20 || cfg.TransferResumeTTL.Minutes() != 30 {
		t.Fatalf("defaults: group %d window %d reserve %d ttl %v", cfg.TransferGroup, cfg.TransferWindow, cfg.DownloadReserve, cfg.TransferResumeTTL)
	}
	t.Setenv("CAFI_TRANSFER_GROUP", "256KiB")
	t.Setenv("CAFI_TRANSFER_WINDOW", "16")
	t.Setenv("CAFI_TRANSFER_RESUME_TTL", "5m")
	if cfg, err = Load(); err != nil || cfg.TransferGroup != 256<<10 || cfg.TransferWindow != 16 || cfg.TransferResumeTTL.Minutes() != 5 {
		t.Fatalf("settings not read: %v %+v", err, cfg)
	}
	for name, bad := range map[string]string{
		"CAFI_TRANSFER_GROUP":      "3MiB", // over 2 MiB: a slice would not fit a gRPC message
		"CAFI_TRANSFER_WINDOW":     "0",
		"CAFI_TRANSFER_RESUME_TTL": "soon",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, bad)
			if _, err := Load(); err == nil {
				t.Fatalf("%s=%s accepted", name, bad)
			}
		})
	}
	t.Setenv("CAFI_TRANSFER_GROUP", "3000")
	if _, err := Load(); err == nil {
		t.Fatal("a group that is not a power of two was accepted")
	}
}

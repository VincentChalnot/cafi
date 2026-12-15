package config

import (
	"fmt"
	"strings"

	"github.com/spf13/viper"
)

// SourceConfig describes a single source in the server config.
type SourceConfig struct {
	ID    string `mapstructure:"id"`
	Token string `mapstructure:"token"`
}

// UserConfig describes a single user and their sources.
type UserConfig struct {
	ID      string         `mapstructure:"id"`
	Sources []SourceConfig `mapstructure:"sources"`
}

// Config is the top-level server configuration.
type Config struct {
	GRPCAddr    string       `mapstructure:"grpc_addr"`
	DatabaseURL string       `mapstructure:"database_url"`
	Users       []UserConfig `mapstructure:"users"`

	// HTTPAddr is the listen address of the HTTP API.
	HTTPAddr string
	// CORSOrigins is the allowlist of browser origins (HTTP_CORS_ORIGINS).
	CORSOrigins []string
	// JWTSecret signs web tokens (CAFI_JWT_SECRET). It is optional here: the
	// admin commands that do not need it must keep working without it; `serve`
	// and `webtoken create` require it.
	JWTSecret string
	// MarkersFile extends the default project marker table (CAFI_MARKERS_FILE).
	MarkersFile string
	// LogLevel is the slog level of the HTTP API: debug, info, warn, error.
	LogLevel string
}

// Load reads configuration from environment variables.
func Load() (*Config, error) {
	v := viper.New()
	v.AutomaticEnv()
	v.SetDefault("PORT", "50051")
	v.SetDefault("HTTP_PORT", "8080")
	v.SetDefault("CAFI_LOG_LEVEL", "info")

	for _, name := range []string{"PORT", "HTTP_PORT", "DATABASE_URL", "HTTP_CORS_ORIGINS", "CAFI_JWT_SECRET", "CAFI_LOG_LEVEL", "CAFI_MARKERS_FILE"} {
		if err := v.BindEnv(name); err != nil {
			return nil, fmt.Errorf("binding %s: %w", name, err)
		}
	}

	var cfg Config
	cfg.GRPCAddr = ":" + v.GetString("PORT")
	cfg.HTTPAddr = ":" + v.GetString("HTTP_PORT")
	cfg.DatabaseURL = v.GetString("DATABASE_URL")
	cfg.JWTSecret = v.GetString("CAFI_JWT_SECRET")
	cfg.LogLevel = v.GetString("CAFI_LOG_LEVEL")
	cfg.MarkersFile = v.GetString("CAFI_MARKERS_FILE")
	for _, o := range strings.Split(v.GetString("HTTP_CORS_ORIGINS"), ",") {
		if o = strings.TrimSpace(o); o != "" {
			cfg.CORSOrigins = append(cfg.CORSOrigins, o)
		}
	}

	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL environment variable is required")
	}

	return &cfg, nil
}

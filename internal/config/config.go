package config

import (
	"fmt"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/processors"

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
	// AuthFile is the OIDC and session configuration (CAFI_AUTH_FILE). Unset:
	// web tokens only, as before.
	AuthFile string
	// MarkersFile extends the default project marker table (CAFI_MARKERS_FILE).
	MarkersFile string
	// TidyFile extends the default tidy layout, the target tree of tidy plans (CAFI_TIDY_FILE).
	TidyFile string
	// PreviewsDir enables previews and holds their cache (CAFI_PREVIEWS_DIR); PreviewsCacheSize bounds it
	// (CAFI_PREVIEWS_CACHE_SIZE, default 2GiB).
	PreviewsDir       string
	PreviewsCacheSize int64
	// PreviewsArtifactSize bounds the previews made while files are pulled (CAFI_PREVIEWS_ARTIFACT_SIZE, default 5GiB).
	PreviewsArtifactSize int64
	// ImmichURL and ImmichAPIKey (CAFI_IMMICH_URL, CAFI_IMMICH_API_KEY) let previews of the pictures Immich manages
	// come from Immich's own thumbnails; the key needs only the asset.view permission.
	ImmichURL, ImmichAPIKey string
	// ProcessorsFile is the processors configuration (CAFI_PROCESSORS_FILE).
	// Empty disables content indexation.
	ProcessorsFile string
	// StagingDir is where pulled bytes wait for the processors
	// (CAFI_STAGING_DIR); StagingMaxBytes caps it (CAFI_STAGING_MAX_BYTES) and
	// MaxBlobSize is the largest blob ever pulled (CAFI_MAX_BLOB_SIZE).
	StagingDir      string
	StagingMaxBytes int64
	MaxBlobSize     int64
	// DownloadDir is where an original being downloaded is verified, as a
	// private file unlinked at creation (CAFI_DOWNLOAD_DIR; empty: the system
	// temporary directory). DownloadMaxBytes bounds what all running downloads
	// hold at once (CAFI_DOWNLOAD_MAX_BYTES) and so the largest file that can
	// be downloaded.
	DownloadDir      string
	DownloadMaxBytes int64
	// DownloadReserve is the part of the staging quota that extraction never
	// uses, so a download can always get its window (CAFI_DOWNLOAD_RESERVE).
	DownloadReserve int64
	// TransferGroup is the size of the groups a transfer is verified in
	// (CAFI_TRANSFER_GROUP), TransferWindow how many are in flight at once
	// (CAFI_TRANSFER_WINDOW) and TransferResumeTTL how long the groups of an
	// interrupted pull are kept for a resume (CAFI_TRANSFER_RESUME_TTL).
	TransferGroup     int64
	TransferWindow    int
	TransferResumeTTL time.Duration
	// AIFile is the configuration of the embedding service and, later, the LLM
	// (CAFI_AI_FILE). Unset: no embeddings, no semantic search.
	AIFile string
	// IndexWorkers is the number of blobs processed at once (CAFI_INDEX_WORKERS).
	IndexWorkers int
	// LogLevel is the slog level of the HTTP API: debug, info, warn, error.
	LogLevel string
	// LogSensitive (CAFI_LOG_SENSITIVE=1) also logs the full text of internal
	// errors, which can quote queries, paths, file names and tokens. For debugging only.
	LogSensitive bool
}

// Load reads configuration from environment variables.
func Load() (*Config, error) { return load(true) }

// LoadWithoutDatabase is Load for the commands that never touch the database
// (processors list/test): DATABASE_URL is not required.
func LoadWithoutDatabase() (*Config, error) { return load(false) }

func load(requireDB bool) (*Config, error) {
	v := viper.New()
	v.AutomaticEnv()
	v.SetDefault("PORT", "50051")
	v.SetDefault("HTTP_PORT", "8080")
	v.SetDefault("CAFI_LOG_LEVEL", "info")
	v.SetDefault("CAFI_STAGING_DIR", "/var/lib/cafi/staging")
	v.SetDefault("CAFI_STAGING_MAX_BYTES", "10GiB")
	v.SetDefault("CAFI_MAX_BLOB_SIZE", "2GiB")
	v.SetDefault("CAFI_DOWNLOAD_MAX_BYTES", "4GiB")
	v.SetDefault("CAFI_DOWNLOAD_RESERVE", "128MiB")
	v.SetDefault("CAFI_TRANSFER_GROUP", "1MiB")
	v.SetDefault("CAFI_TRANSFER_WINDOW", 8)
	v.SetDefault("CAFI_TRANSFER_RESUME_TTL", "30m")
	v.SetDefault("CAFI_INDEX_WORKERS", 2)

	for _, name := range []string{"PORT", "HTTP_PORT", "DATABASE_URL", "HTTP_CORS_ORIGINS", "CAFI_JWT_SECRET", "CAFI_LOG_LEVEL", "CAFI_LOG_SENSITIVE", "CAFI_MARKERS_FILE", "CAFI_TIDY_FILE", "CAFI_PREVIEWS_DIR", "CAFI_PREVIEWS_CACHE_SIZE", "CAFI_PREVIEWS_ARTIFACT_SIZE", "CAFI_IMMICH_URL", "CAFI_IMMICH_API_KEY",
		"CAFI_PROCESSORS_FILE", "CAFI_STAGING_DIR", "CAFI_STAGING_MAX_BYTES", "CAFI_MAX_BLOB_SIZE", "CAFI_INDEX_WORKERS", "CAFI_AI_FILE", "CAFI_AUTH_FILE", "CAFI_SESSION_KEY"} {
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
	cfg.LogSensitive = v.GetBool("CAFI_LOG_SENSITIVE")
	cfg.MarkersFile = v.GetString("CAFI_MARKERS_FILE")
	cfg.TidyFile = v.GetString("CAFI_TIDY_FILE")
	cfg.PreviewsDir = v.GetString("CAFI_PREVIEWS_DIR")
	cfg.ImmichURL, cfg.ImmichAPIKey = v.GetString("CAFI_IMMICH_URL"), v.GetString("CAFI_IMMICH_API_KEY")
	cfg.ProcessorsFile = v.GetString("CAFI_PROCESSORS_FILE")
	cfg.AIFile = v.GetString("CAFI_AI_FILE")
	cfg.AuthFile = v.GetString("CAFI_AUTH_FILE")
	cfg.StagingDir = v.GetString("CAFI_STAGING_DIR")
	cfg.IndexWorkers = v.GetInt("CAFI_INDEX_WORKERS")
	cfg.DownloadDir = v.GetString("CAFI_DOWNLOAD_DIR")
	var err error
	if cfg.DownloadMaxBytes, err = parseBytes(v.GetString("CAFI_DOWNLOAD_MAX_BYTES")); err != nil {
		return nil, fmt.Errorf("CAFI_DOWNLOAD_MAX_BYTES: %w", err)
	}
	if cfg.DownloadReserve, err = parseBytes(v.GetString("CAFI_DOWNLOAD_RESERVE")); err != nil {
		return nil, fmt.Errorf("CAFI_DOWNLOAD_RESERVE: %w", err)
	}
	if cfg.TransferGroup, err = parseBytes(v.GetString("CAFI_TRANSFER_GROUP")); err != nil {
		return nil, fmt.Errorf("CAFI_TRANSFER_GROUP: %w", err)
	}
	if g := cfg.TransferGroup; g < 2048 || g > 2<<20 || g&(g-1) != 0 {
		return nil, fmt.Errorf("CAFI_TRANSFER_GROUP: a power of two between 2KiB and 2MiB, not %d", g)
	}
	if cfg.TransferWindow = v.GetInt("CAFI_TRANSFER_WINDOW"); cfg.TransferWindow < 1 || cfg.TransferWindow > 64 {
		return nil, fmt.Errorf("CAFI_TRANSFER_WINDOW: between 1 and 64 groups, not %d", cfg.TransferWindow)
	}
	if cfg.TransferResumeTTL, err = time.ParseDuration(v.GetString("CAFI_TRANSFER_RESUME_TTL")); err != nil || cfg.TransferResumeTTL <= 0 {
		return nil, fmt.Errorf("CAFI_TRANSFER_RESUME_TTL: a positive duration such as 30m")
	}
	if cfg.StagingMaxBytes, err = parseBytes(v.GetString("CAFI_STAGING_MAX_BYTES")); err != nil {
		return nil, fmt.Errorf("CAFI_STAGING_MAX_BYTES: %w", err)
	}
	if cfg.MaxBlobSize, err = parseBytes(v.GetString("CAFI_MAX_BLOB_SIZE")); err != nil {
		return nil, fmt.Errorf("CAFI_MAX_BLOB_SIZE: %w", err)
	}
	if size := v.GetString("CAFI_PREVIEWS_CACHE_SIZE"); size != "" {
		if cfg.PreviewsCacheSize, err = parseBytes(size); err != nil {
			return nil, fmt.Errorf("CAFI_PREVIEWS_CACHE_SIZE: %w", err)
		}
	}
	if size := v.GetString("CAFI_PREVIEWS_ARTIFACT_SIZE"); size != "" {
		if cfg.PreviewsArtifactSize, err = parseBytes(size); err != nil {
			return nil, fmt.Errorf("CAFI_PREVIEWS_ARTIFACT_SIZE: %w", err)
		}
	}
	if cfg.IndexWorkers < 1 {
		return nil, fmt.Errorf("CAFI_INDEX_WORKERS must be at least 1")
	}
	for _, o := range strings.Split(v.GetString("HTTP_CORS_ORIGINS"), ",") {
		if o = strings.TrimSpace(o); o != "" {
			cfg.CORSOrigins = append(cfg.CORSOrigins, o)
		}
	}

	if requireDB && cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL environment variable is required")
	}

	return &cfg, nil
}

// parseBytes reads a size such as "10GiB" or a plain number of bytes.
func parseBytes(s string) (int64, error) { return processors.ParseSize(s) }

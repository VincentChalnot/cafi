package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/VincentChalnot/cafi/internal/config"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/httpapi"
	"github.com/VincentChalnot/cafi/internal/previews"
	"github.com/VincentChalnot/cafi/internal/processors"
)

// newPreviews builds the previews service when CAFI_PREVIEWS_DIR is set: nil, nil otherwise. Renditions are made by
// the Go decoders and by the tools of the extraction toolchain (pdftoppm, ffmpeg) under the sandbox of the content
// processors; pictures Immich manages come from Immich's thumbnails when CAFI_IMMICH_URL is set.
func newPreviews(cfg *config.Config, database *db.DB, skipPaths []string) (*previews.Service, error) {
	if cfg.PreviewsDir == "" {
		return nil, nil
	}
	pc, err := processors.Parse(nil, "previews")
	if cfg.ProcessorsFile != "" {
		pc, err = processors.Load(cfg.ProcessorsFile)
	}
	if err != nil {
		return nil, err
	}
	work := filepath.Join(cfg.PreviewsDir, ".work")
	if err := os.MkdirAll(work, 0o700); err != nil {
		return nil, fmt.Errorf("creating the previews work directory: %w", err)
	}
	exe, _ := os.Executable()
	pcfg := previews.Config{
		CacheDir: filepath.Join(cfg.PreviewsDir, "cache"), CacheSize: cfg.PreviewsCacheSize, SkipPaths: skipPaths,
		ArtifactDir: filepath.Join(cfg.PreviewsDir, "artifacts"), ArtifactSize: cfg.PreviewsArtifactSize,
		RequestPull: database.EnqueuePreview,
		Runner:      &processors.Runner{Config: pc, WorkDir: work, SandboxExe: exe},
	}
	// The links handed out with a card are signed with a key derived from the server's secret.
	m := hmac.New(sha256.New, []byte(cfg.JWTSecret))
	m.Write([]byte("cafi previews v1"))
	pcfg.Key = m.Sum(nil)
	if cfg.ImmichURL != "" {
		if cfg.ImmichAPIKey == "" {
			return nil, fmt.Errorf("CAFI_IMMICH_API_KEY is empty: it is required with CAFI_IMMICH_URL")
		}
		pcfg.Immich = &previews.Immich{BaseURL: cfg.ImmichURL, APIKey: cfg.ImmichAPIKey}
	}
	return previews.New(database.Pool, pcfg)
}

func previewsOptions(svc *previews.Service) []func(*httpapi.Config) {
	if svc == nil {
		return nil
	}
	return []func(*httpapi.Config){func(c *httpapi.Config) { c.Previews = svc }}
}

// prunePreviews deletes the previews of files that have no live path any more.
func prunePreviews(ctx context.Context, svc *previews.Service, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n, err := svc.PruneArtifacts(ctx); err != nil {
				log.Printf("previews: pruning: %v", err)
			} else if n > 0 {
				log.Printf("previews: %d preview file(s) of vanished files deleted", n)
			}
		}
	}
}

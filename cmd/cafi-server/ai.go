package main

import (
	"context"
	"fmt"
	"log"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/config"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/embed"
	"github.com/VincentChalnot/cafi/internal/httpapi"
	"github.com/spf13/cobra"
)

// loadAI reads CAFI_AI_FILE; nil without error when it is not set.
func loadAI(cfg *config.Config) (*aiconfig.Config, error) {
	if cfg.AIFile == "" {
		return nil, nil
	}
	return aiconfig.Load(cfg.AIFile)
}

// newEmbedService builds the embedding service from the configuration: nil
// (no error) when there is none or it is disabled. It records the model and
// makes it the active one.
func newEmbedService(ctx context.Context, cfg *config.Config, database *db.DB) (*embed.Service, aiconfig.Embedder, error) {
	ai, err := loadAI(cfg)
	if err != nil || ai == nil || !ai.Embedder.On() {
		return nil, aiconfig.Embedder{}, err
	}
	svc, err := embed.New(ctx, database, embed.NewClient(ai.Embedder, aiconfig.APIKey()), newLogger(cfg.LogLevel))
	return svc, ai.Embedder, err
}

// startEmbedder runs the embedding workers; nil when embeddings are off.
func startEmbedder(ctx context.Context, cfg *config.Config, database *db.DB) (*embed.Service, error) {
	svc, ec, err := newEmbedService(ctx, cfg, database)
	if err != nil || svc == nil {
		if err == nil {
			log.Printf("Embeddings disabled: CAFI_AI_FILE is not set (or [embedder] is disabled)")
		}
		return nil, err
	}
	fusion = httpapi.Fusion{K: ec.Search.K, RRFK: ec.Search.RRFK, Filename: ec.Search.Filename, Content: ec.Search.Content, Semantic: ec.Search.Semantic}
	if err := svc.Start(ctx); err != nil {
		return nil, err
	}
	log.Printf("Embeddings enabled (model %s, %d dimensions, %s)", ec.Model, ec.Dimension, ec.Endpoint)
	return svc, nil
}

// fusion is the search fusion configured with the embedder.
var fusion httpapi.Fusion

// searchOptions wires the embedder into the HTTP API.
func searchOptions(svc *embed.Service) []func(*httpapi.Config) {
	if svc == nil {
		return nil
	}
	return []func(*httpapi.Config){func(c *httpapi.Config) { c.Embedder, c.Fusion = svc, fusion }}
}

func embedCmd() *cobra.Command {
	var model string
	var limit int
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "embed",
		Short: "Embed the extracted content that has no vectors yet (backfill), without any client or original file",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			database, pool, cfg, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			ai, err := loadAI(cfg)
			if err != nil {
				return err
			}
			if ai == nil || !ai.Embedder.On() {
				return fmt.Errorf("CAFI_AI_FILE is not set, or [embedder] is disabled")
			}
			ec := ai.Embedder
			if model != "" && model != ec.Model {
				return fmt.Errorf("--model %q is not the configured model %q: a model change is a configuration change (new model, same dimension rules); edit CAFI_AI_FILE", model, ec.Model)
			}
			out := cmd.OutOrStdout()
			if dryRun {
				// Read-only: neither the model nor the queue may change, whatever the
				// server is running.
				id := 0 // a model that is not recorded yet has no queue rows
				m, err := database.FindModel(ctx, ec.Model)
				if err != nil {
					return err
				}
				if m != nil {
					if m.Dimension != ec.Dimension {
						return fmt.Errorf("model %q was recorded with %d dimensions, the configuration says %d: a model's dimension cannot change, give the new configuration a new model code", m.Code, m.Dimension, ec.Dimension)
					}
					id = m.ID
				}
				n, err := database.CountEmbeddingCandidates(ctx, id, limit)
				if err != nil {
					return err
				}
				_, _ = fmt.Fprintf(out, "%d blob(s) would be embedded with %s (%d dimensions)\n", n, ec.Model, ec.Dimension)
				return nil
			}
			svc, err := embed.New(ctx, database, embed.NewClient(ec, aiconfig.APIKey()), newLogger(cfg.LogLevel))
			if err != nil {
				return err
			}
			n, err := database.EnqueueEmbeddings(ctx, svc.Model.ID, limit)
			if err != nil {
				return err
			}
			_, _ = fmt.Fprintf(out, "%d blob(s) queued for %s\n", n, svc.Model.Code)
			done, err := svc.RunOnce(ctx)
			_, _ = fmt.Fprintf(out, "%d blob(s) embedded\n", done)
			return err
		},
	}
	cmd.Flags().StringVar(&model, "model", "", "Model code (must be the configured one)")
	cmd.Flags().IntVar(&limit, "limit", 0, "Queue at most this many blobs")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Only count")

	cmd.AddCommand(&cobra.Command{
		Use:   "status",
		Short: "The embedding queue and the number of vectors of the active model",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			m, err := database.ActiveModel(ctx)
			if err != nil || m == nil {
				if err == nil {
					_, _ = fmt.Fprintln(cmd.OutOrStdout(), "no active embedding model")
				}
				return err
			}
			q, vectors, err := database.EmbedCountsAll(ctx, m.ID)
			if err != nil {
				return err
			}
			idx, _ := database.HasVectorIndex(ctx, m)
			out := cmd.OutOrStdout()
			_, _ = fmt.Fprintf(out, "model %s, %d dimensions, %d vectors, HNSW index: %v\n", m.Code, m.Dimension, vectors, idx)
			for _, st := range []string{db.EmbedPending, db.EmbedProcessing, db.EmbedDone, db.EmbedFailed} {
				_, _ = fmt.Fprintf(out, "%-11s %d\n", st, q[st])
			}
			return nil
		},
	})
	cmd.AddCommand(&cobra.Command{
		Use:   "index",
		Short: "Build the HNSW index of the active model (slow on millions of vectors: raise maintenance_work_mem first)",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			m, err := database.ActiveModel(ctx)
			if err != nil || m == nil {
				if err == nil {
					err = fmt.Errorf("no active embedding model: run the server or `cafi-server embed` once")
				}
				return err
			}
			built, err := database.EnsureVectorIndex(ctx, m, 0)
			if err != nil {
				return err
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "index built: %v\n", built)
			return nil
		},
	})
	cmd.AddCommand(&cobra.Command{
		Use:   "retry",
		Short: "Queue again the blobs whose embedding failed",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			m, err := database.ActiveModel(ctx)
			if err != nil || m == nil {
				return err
			}
			n, err := database.RetryFailedEmbeddings(ctx, m.ID)
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%d blob(s) queued again\n", n)
			return err
		},
	})
	return cmd
}

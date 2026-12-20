package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/VincentChalnot/cafi/internal/auth"
	"github.com/VincentChalnot/cafi/internal/config"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/download"
	"github.com/VincentChalnot/cafi/internal/folders"
	"github.com/VincentChalnot/cafi/internal/indexer"
	"github.com/VincentChalnot/cafi/internal/markers"
	"github.com/VincentChalnot/cafi/internal/processors"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/server"
	"github.com/VincentChalnot/cafi/internal/staging"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
)

func main() {
	// Processors run under resource limits applied by this binary re-executed
	// as the sandbox helper: this must come first.
	processors.RunSandboxChild()
	var rootCmd = &cobra.Command{Use: "cafi-server"}

	rootCmd.AddCommand(serveCmd())
	rootCmd.AddCommand(userCmd())
	rootCmd.AddCommand(sourceCmd())
	rootCmd.AddCommand(tokenCmd())
	rootCmd.AddCommand(migrateCmd())
	rootCmd.AddCommand(secretCmd())
	rootCmd.AddCommand(webtokenCmd())
	rootCmd.AddCommand(authCmd())
	rootCmd.AddCommand(auditCmd())
	rootCmd.AddCommand(foldersCmd())
	rootCmd.AddCommand(processorsCmd())
	rootCmd.AddCommand(indexCmd())
	rootCmd.AddCommand(reindexCmd())
	rootCmd.AddCommand(embedCmd())
	rootCmd.AddCommand(classifyCmd())
	rootCmd.AddCommand(pdfEvalCmd())
	rootCmd.AddCommand(importCmd())
	rootCmd.AddCommand(duplicatesCmd())
	rootCmd.AddCommand(tidyCmd())

	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// initDBNoMigrate connects to the database without running migrations, so
// that the "migrate" subcommands can control migration execution explicitly.
func initDBNoMigrate(ctx context.Context) (*db.DB, *pgxpool.Pool, *config.Config, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to load config: %w", err)
	}

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to connect to database: %w", err)
	}

	set, err := markers.Load(cfg.MarkersFile)
	if err != nil {
		pool.Close()
		return nil, nil, nil, fmt.Errorf("failed to load the project markers: %w", err)
	}
	database := db.New(pool)
	database.Markers = set
	return database, pool, cfg, nil
}

// initDB connects to the database and applies all pending migrations.
func initDB(ctx context.Context) (*db.DB, *pgxpool.Pool, *config.Config, error) {
	database, pool, cfg, err := initDBNoMigrate(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := database.RunMigrations(ctx); err != nil {
		pool.Close()
		return nil, nil, nil, fmt.Errorf("failed to run migrations: %w", err)
	}
	return database, pool, cfg, nil
}

func serveCmd() *cobra.Command {
	var verbose bool
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the gRPC and HTTP servers",
		Run: func(cmd *cobra.Command, args []string) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			database, pool, cfg, err := initDB(ctx)
			if err != nil {
				log.Fatal(err)
			}
			defer pool.Close()
			// Sessions left open by a server that stopped are over: their streams are gone.
			if err := database.InterruptSourceSyncs(ctx); err != nil {
				log.Printf("Closing the sync sessions of the previous run: %v", err)
			}

			// The embedding service (CAFI_AI_FILE): vectors of the extracted content,
			// and the semantic arms of the search.
			embedder, err := startEmbedder(ctx, cfg, database)
			if err != nil {
				log.Fatalf("Embeddings: %v", err)
			}

			// Classification workers, when [classify] run = true.
			classifier, err := startClassifier(ctx, cfg, database)
			if err != nil {
				log.Fatalf("Classification: %v", err)
			}

			// The HTTP API needs its signing key: fail before listening on anything.
			review, curator, err := reviewOptions(cfg, database, embedder, classifier)
			if err != nil {
				log.Fatalf("Review API: %v", err)
			}
			tidyStore, err := newTidyStore(cfg, database)
			if err != nil {
				log.Fatalf("Tidy plans: %v", err)
			}
			go runTidySweeps(ctx, tidyStore, 10*time.Minute)
			previewSvc, err := newPreviews(cfg, database, tidyStore.Protected)
			if err != nil {
				log.Fatalf("Previews: %v", err)
			}
			if previewSvc != nil {
				go prunePreviews(ctx, previewSvc, time.Hour)
			}
			// Clients attached between scans serve downloads of originals; nothing
			// depends on content indexation. The HTTP layer reaches originals
			// through internal/download.Service only, with a target resolved
			// under the caller's authorization. The same relay serves both sides:
			// the gRPC server attaches clients to it, the HTTP API opens downloads on it.
			// One staging store holds what is pulled for extraction and the windows of
			// downloads: one directory, one lock, one quota.
			var store *staging.Transient
			if cfg.ProcessorsFile != "" {
				if store, err = staging.Open(cfg.StagingDir, cfg.StagingMaxBytes); err != nil {
					log.Fatalf("Staging: %v", err)
				}
			} else if store, err = staging.Open(cfg.StagingDir, cfg.StagingMaxBytes); err != nil {
				// Downloads alone do not need a staging directory: without one, they use the whole-file path.
				log.Printf("Staging unavailable (%v): downloads use the whole-file path and local sources are not served", err)
				store = nil
			}
			var stagingStore staging.Store
			if store != nil {
				configureStaging(cfg, store)
				stagingStore = store
				defer store.Close()
			}
			downloads := download.NewRelay(download.Options{
				Store: stagingStore, Group: cfg.TransferGroup, Window: cfg.TransferWindow,
				TempDir: cfg.DownloadDir, MaxBytes: cfg.DownloadMaxBytes,
			})
			var downloadService download.Service = downloads
			if store != nil {
				downloadService = download.NewLocal(database.LocalSourceRoot, store, downloads, cfg.TransferGroup, cfg.TransferWindow)
			}
			opts := append(append(searchOptions(embedder), review...), tidyOptions(tidyStore)...)
			opts = append(opts, previewsOptions(previewSvc)...)
			httpServer, err := newHTTPServer(cfg, database, append(opts, downloadOptions(downloadService))...)
			if err != nil {
				log.Fatal(err)
			}

			// Expired sessions and unfinished logins are swept every hour.
			go func() {
				t := time.NewTicker(time.Hour)
				defer t.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-t.C:
						if _, err := database.PurgeSessions(ctx, time.Now()); err != nil {
							log.Printf("Purging sessions: %v", err)
						}
					}
				}
			}()

			// Folder statistics are recomputed in the background after sync
			// sessions; a database populated before they existed is backfilled now.
			folderWorker := folders.NewMaintainer(database, folders.DefaultDebounce)
			folderWorker.OnRebuilt(rescanHook(curator, classifier, tidyStore, database))
			go folderWorker.Run(ctx)
			if err := folderWorker.Backfill(ctx); err != nil {
				log.Printf("Checking folder statistics: %v", err)
			}

			// Set up auth interceptor
			authInterceptor := auth.NewInterceptor(database)
			if err := authInterceptor.LoadTokens(ctx); err != nil {
				log.Fatalf("Failed to load tokens: %v", err)
			}

			grpcServer := grpc.NewServer(
				grpc.StreamInterceptor(authInterceptor.StreamInterceptor()),
				grpc.UnaryInterceptor(authInterceptor.UnaryInterceptor()),
			)
			grpcIndexer := server.NewIndexerServer(database, verbose)
			grpcIndexer.Folders = folderWorker
			grpcIndexer.Relay = downloads

			// Content indexation: queue, workers, staging (CAFI_PROCESSORS_FILE).
			var pv indexer.PreviewMaker
			if previewSvc != nil {
				pv = previewSvc
			}
			content, err := newIndexer(cfg, database, pv, store, false)
			if err != nil {
				log.Fatalf("Content indexation: %v", err)
			}
			if content != nil {
				grpcIndexer.Content = content
				if err := content.Start(ctx); err != nil {
					log.Fatalf("Content indexation: %v", err)
				}
				log.Printf("Content indexation enabled (%s, %d worker(s), staging %s)", cfg.ProcessorsFile, cfg.IndexWorkers, cfg.StagingDir)
			} else {
				log.Printf("Content indexation disabled: CAFI_PROCESSORS_FILE is not set")
			}
			cafiv1.RegisterIndexerServer(grpcServer, grpcIndexer)

			lis, err := net.Listen("tcp", cfg.GRPCAddr)
			if err != nil {
				log.Fatalf("Failed to listen: %v", err)
			}

			// Graceful shutdown. stopWorkers is shared with the failure path below:
			// whoever gets there first cancels and joins, once.
			var stopOnce sync.Once
			stopWorkers := func() {
				stopOnce.Do(func() {
					cancel()
					if content != nil {
						content.Wait()
						_ = content.Close()
					}
					if embedder != nil {
						embedder.Wait()
					}
					if classifier != nil {
						classifier.Wait()
					}
				})
			}
			sigCh := make(chan os.Signal, 1)
			signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
			shutdownDone := make(chan struct{})
			go func() {
				defer close(shutdownDone)
				sig := <-sigCh
				log.Printf("Received signal %v, shutting down gracefully...", sig)
				shutdownCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				_ = httpServer.Shutdown(shutdownCtx)
				// A session draining the queue may last for minutes: wait a little, then cut.
				stopped := make(chan struct{})
				go func() { grpcServer.GracefulStop(); close(stopped) }()
				select {
				case <-stopped:
				case <-shutdownCtx.Done():
					grpcServer.Stop()
				}
				stopWorkers()
			}()

			go func() {
				log.Printf("HTTP API listening on %s", cfg.HTTPAddr)
				if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
					log.Fatalf("HTTP server error: %v", err)
				}
			}()

			log.Printf("gRPC server listening on %s", cfg.GRPCAddr)
			if err := serveAndJoin(func() error { return grpcServer.Serve(lis) }, shutdownDone, stopWorkers); err != nil {
				fmt.Fprintf(os.Stderr, "Server error: %v\n", err)
				os.Exit(1)
			}
		},
	}
	cmd.Flags().BoolVarP(&verbose, "verbose", "v", false, "Enable verbose logging")
	return cmd
}

func userCmd() *cobra.Command {
	userCmd := &cobra.Command{
		Use:   "user",
		Short: "Manage users",
	}

	userCmd.AddCommand(&cobra.Command{
		Use:     "add <username>",
		Aliases: []string{"create", "new"},
		Short:   "Create a new user",
		Args:    cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				log.Fatal(err)
			}
			defer pool.Close()

			id, err := database.CreateUser(ctx, args[0])
			if err != nil {
				log.Fatalf("Failed to create user: %v", err)
			}
			fmt.Printf("User %q created (id=%d)\n", args[0], id)
		},
	})

	userCmd.AddCommand(&cobra.Command{
		Use:     "remove <username>",
		Aliases: []string{"rm", "delete"},
		Short:   "Remove a user",
		Args:    cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				log.Fatal(err)
			}
			defer pool.Close()

			if err := database.DeleteUser(ctx, args[0]); err != nil {
				log.Fatalf("Failed to remove user: %v", err)
			}
			fmt.Printf("User %q removed\n", args[0])
		},
	})
	userCmd.AddCommand(&cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List all users",
		Run: func(cmd *cobra.Command, args []string) {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				log.Fatal(err)
			}
			defer pool.Close()

			users, err := database.ListUsers(ctx)
			if err != nil {
				log.Fatalf("Failed to list users: %v", err)
			}
			fmt.Printf("%-20s\n", "USERNAME")
			fmt.Printf("%-20s\n", "--------")
			for _, user := range users {
				fmt.Printf("%-20s\n", user)
			}
		},
	})

	userCmd.AddCommand(accountToggles()...)
	return userCmd
}

func sourceCmd() *cobra.Command {
	sourceCmd := &cobra.Command{
		Use:   "source",
		Short: "Manage sources",
	}

	var strategy string
	var localPath string

	createCmd := &cobra.Command{
		Use:     "add <username> <code>",
		Aliases: []string{"create", "new"},
		Short:   "Create a new source",
		Args:    cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()

			userID, err := database.GetUserID(ctx, args[0])
			if err != nil {
				return fmt.Errorf("invalid user %q: %w", args[0], err)
			}

			stratVal := parseStrategy(strategy)
			var pathPtr *string
			if localPath != "" {
				pathPtr = &localPath
			}

			if stratVal == 1 { // local
				if localPath == "" {
					return fmt.Errorf("--path is required when strategy is local")
				}
				if _, err := os.Stat(localPath); os.IsNotExist(err) {
					return fmt.Errorf("path %q does not exist on the server filesystem", localPath)
				}
			}

			id, err := database.CreateSource(ctx, userID, args[1], stratVal, pathPtr)
			if err != nil {
				return fmt.Errorf("failed to create source: %w", err)
			}
			cliAudit(ctx, database, "source_added", id, map[string]any{"code": args[1], "owner": args[0], "strategy": strategy})
			fmt.Printf("Source %q created (id=%d)\n", args[1], id)
			return nil
		},
	}
	createCmd.Flags().StringVar(&strategy, "strategy", "none", "Source strategy (none|local|remote)")
	createCmd.Flags().StringVar(&localPath, "path", "", "Local path on the server filesystem (required for local strategy)")
	sourceCmd.AddCommand(createCmd)

	sourceCmd.AddCommand(&cobra.Command{
		Use:     "remove <username> <code>",
		Aliases: []string{"rm", "delete"},
		Short:   "Remove a source",
		Args:    cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()

			userID, err := database.GetUserID(ctx, args[0])
			if err != nil {
				return fmt.Errorf("invalid user %q: %w", args[0], err)
			}

			if err := database.DeleteSource(ctx, userID, args[1]); err != nil {
				return fmt.Errorf("failed to remove source: %w", err)
			}
			fmt.Printf("Source %q removed\n", args[1])
			return nil
		},
	})

	var updateStrategy string
	var updatePath string
	updateCmd := &cobra.Command{
		Use:   "update <username> <code>",
		Short: "Update a source",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()

			userID, err := database.GetUserID(ctx, args[0])
			if err != nil {
				return fmt.Errorf("invalid user %q: %w", args[0], err)
			}

			stratVal := parseStrategy(updateStrategy)
			var pathPtr *string
			if updatePath != "" {
				pathPtr = &updatePath
			}

			if stratVal == 1 { // local
				if updatePath == "" {
					return fmt.Errorf("--path is required when strategy is local")
				}
				if _, err := os.Stat(updatePath); os.IsNotExist(err) {
					return fmt.Errorf("path %q does not exist on the server filesystem", updatePath)
				}
			}

			if err := database.UpdateSource(ctx, userID, args[1], stratVal, pathPtr); err != nil {
				return fmt.Errorf("failed to update source: %w", err)
			}
			fmt.Printf("Source %q updated\n", args[1])
			return nil
		},
	}
	updateCmd.Flags().StringVar(&updateStrategy, "strategy", "none", "Source strategy (none|local|remote)")
	updateCmd.Flags().StringVar(&updatePath, "path", "", "Local path on the server filesystem")
	sourceCmd.AddCommand(updateCmd)

	sourceCmd.AddCommand(&cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List all sources",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()

			sources, err := database.ListSources(ctx)
			if err != nil {
				return fmt.Errorf("failed to list sources: %w", err)
			}

			fmt.Printf("%-5s %-15s %-15s %-10s %-40s\n", "ID", "USERNAME", "CODE", "STRATEGY", "PATH")
			fmt.Printf("%-5s %-15s %-15s %-10s %-40s\n", "----", "--------", "----", "--------", "----")
			for _, s := range sources {
				strategy := "none"
				switch s.Strategy {
				case 1:
					strategy = "local"
				case 2:
					strategy = "remote"
				}
				path := ""
				if s.Path != nil {
					path = *s.Path
				}
				fmt.Printf("%-5d %-15s %-15s %-10s %-40s\n", s.ID, s.Username, s.Code, strategy, path)
			}
			return nil
		},
	})

	return sourceCmd
}

func tokenCmd() *cobra.Command {
	tokenCmd := &cobra.Command{
		Use:   "token",
		Short: "Manage tokens",
	}

	var expireAt string
	createCmd := &cobra.Command{
		Use:     "add <username> <name>",
		Aliases: []string{"create", "new"},
		Short:   "Create a new token",
		Args:    cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()

			userID, err := database.GetUserID(ctx, args[0])
			if err != nil {
				return fmt.Errorf("invalid user %q: %w", args[0], err)
			}

			if expireAt == "" {
				expireAt = "9999-12-31T23:59:59Z"
			}

			secret, hash, err := auth.GenerateSecret()
			if err != nil {
				return fmt.Errorf("failed to generate token: %w", err)
			}

			id, err := database.CreateToken(ctx, userID, args[1], hash, expireAt)
			if err != nil {
				return fmt.Errorf("failed to create token: %w", err)
			}
			fmt.Printf("Token %q created (id=%d)\n", args[1], id)
			fmt.Printf("Token: %s\n", auth.FormatToken(id, secret))
			return nil
		},
	}
	createCmd.Flags().StringVar(&expireAt, "expire-at", "", "Expiration datetime (default: far future)")
	tokenCmd.AddCommand(createCmd)

	tokenCmd.AddCommand(&cobra.Command{
		Use:     "remove <username> <name>",
		Aliases: []string{"rm", "delete"},
		Short:   "Remove a token",
		Args:    cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()

			userID, err := database.GetUserID(ctx, args[0])
			if err != nil {
				return fmt.Errorf("invalid user %q: %w", args[0], err)
			}

			if err := database.DeleteToken(ctx, userID, args[1]); err != nil {
				return fmt.Errorf("failed to remove token: %w", err)
			}
			fmt.Printf("Token %q removed\n", args[1])
			return nil
		},
	})

	var refreshExpireAt string
	refreshCmd := &cobra.Command{
		Use:   "refresh <username> <name>",
		Short: "Refresh a token (atomically replaces the hash)",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()

			userID, err := database.GetUserID(ctx, args[0])
			if err != nil {
				return fmt.Errorf("invalid user %q: %w", args[0], err)
			}

			if refreshExpireAt == "" {
				refreshExpireAt = "9999-12-31T23:59:59Z"
			}

			secret, hash, err := auth.GenerateSecret()
			if err != nil {
				return fmt.Errorf("failed to generate token: %w", err)
			}

			tokenID, err := database.GetTokenID(ctx, userID, args[1])
			if err != nil {
				return fmt.Errorf("failed to resolve token id: %w", err)
			}

			if err := database.RefreshToken(ctx, userID, args[1], hash, refreshExpireAt); err != nil {
				return fmt.Errorf("failed to refresh token: %w", err)
			}
			fmt.Printf("Token %q refreshed\n", args[1])
			fmt.Printf("New Token: %s\n", auth.FormatToken(tokenID, secret))
			return nil
		},
	}
	refreshCmd.Flags().StringVar(&refreshExpireAt, "expire-at", "", "Expiration datetime (default: far future)")
	tokenCmd.AddCommand(refreshCmd)

	tokenCmd.AddCommand(&cobra.Command{
		Use:   "add-source <username> <tokenname> <code> [code...]",
		Short: "Link source(s) to a token",
		Args:  cobra.MinimumNArgs(3),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()

			userID, err := database.GetUserID(ctx, args[0])
			if err != nil {
				return fmt.Errorf("invalid user %q: %w", args[0], err)
			}

			tokenID, err := database.GetTokenID(ctx, userID, args[1])
			if err != nil {
				return fmt.Errorf("failed to get token ID for %q: %w", args[1], err)
			}

			var sourceIDs []int
			for _, code := range args[2:] {
				sid, err := database.GetSourceID(ctx, userID, code)
				if err != nil {
					return fmt.Errorf("failed to get source ID for code %q: %w", code, err)
				}
				sourceIDs = append(sourceIDs, sid)
			}

			if err := database.AddTokenSources(ctx, tokenID, sourceIDs); err != nil {
				return fmt.Errorf("failed to add sources to token: %w", err)
			}
			fmt.Printf("Added %d source(s) to token %q\n", len(sourceIDs), args[1])
			return nil
		},
	})

	tokenCmd.AddCommand(&cobra.Command{
		Use:   "remove-source <username> <tokenname> <code> [code...]",
		Short: "Unlink source(s) from a token",
		Args:  cobra.MinimumNArgs(3),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()

			userID, err := database.GetUserID(ctx, args[0])
			if err != nil {
				return fmt.Errorf("invalid user %q: %w", args[0], err)
			}

			tokenID, err := database.GetTokenID(ctx, userID, args[1])
			if err != nil {
				return fmt.Errorf("failed to get token ID for %q: %w", args[1], err)
			}

			var sourceIDs []int
			for _, code := range args[2:] {
				sid, err := database.GetSourceID(ctx, userID, code)
				if err != nil {
					return fmt.Errorf("failed to get source ID for code %q: %w", code, err)
				}
				sourceIDs = append(sourceIDs, sid)
			}

			if err := database.RemoveTokenSources(ctx, tokenID, sourceIDs); err != nil {
				return fmt.Errorf("failed to remove sources from token: %w", err)
			}
			fmt.Printf("Removed %d source(s) from token %q\n", len(sourceIDs), args[1])
			return nil
		},
	})

	tokenCmd.AddCommand(&cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List all tokens",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()

			tokens, err := database.GetAllTokens(ctx)
			if err != nil {
				return fmt.Errorf("failed to list tokens: %w", err)
			}

			// Get all source IDs to resolve their codes
			var allSourceIDs []int
			for _, t := range tokens {
				allSourceIDs = append(allSourceIDs, t.SourceIDs...)
			}
			sourceIDToCode := make(map[int]string)
			if len(allSourceIDs) > 0 {
				codeToID, err := database.GetSourceCodeToID(ctx, allSourceIDs)
				if err != nil {
					return fmt.Errorf("failed to resolve source codes: %w", err)
				}
				for code, id := range codeToID {
					sourceIDToCode[id] = code
				}
			}

			fmt.Printf("%-5s %-15s %-20s %-25s %-s\n", "ID", "USERNAME", "NAME", "EXPIRES_AT", "SOURCES")
			fmt.Printf("%-5s %-15s %-20s %-25s %-s\n", "----", "--------", "----", "----------", "-------")
			for _, t := range tokens {
				var sourceCodes []string
				for _, sid := range t.SourceIDs {
					if code, ok := sourceIDToCode[sid]; ok {
						sourceCodes = append(sourceCodes, code)
					} else {
						sourceCodes = append(sourceCodes, fmt.Sprintf("%d", sid))
					}
				}
				sourcesStr := strings.Join(sourceCodes, ", ")
				fmt.Printf("%-5d %-15s %-20s %-25s %-s\n", t.ID, t.Username, t.Name, t.ExpireAt, sourcesStr)
			}
			return nil
		},
	})

	return tokenCmd
}

func migrateCmd() *cobra.Command {
	migrateCmd := &cobra.Command{
		Use:   "migrate",
		Short: "Manage database migrations (goose)",
	}

	migrateCmd.AddCommand(&cobra.Command{
		Use:   "up",
		Short: "Apply all pending migrations",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDBNoMigrate(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			return database.Up(ctx)
		},
	})

	migrateCmd.AddCommand(&cobra.Command{
		Use:   "down",
		Short: "Roll back the most recently applied migration",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDBNoMigrate(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			return database.Down(ctx)
		},
	})

	migrateCmd.AddCommand(&cobra.Command{
		Use:   "status",
		Short: "Show applied and pending migrations",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDBNoMigrate(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			return database.Status(ctx)
		},
	})

	var migrationsDir string
	createCmd := &cobra.Command{
		Use:   "create <name>",
		Short: "Create a new empty SQL migration in the repo (dev only)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path, err := db.CreateMigration(migrationsDir, args[0])
			if err != nil {
				return err
			}
			fmt.Printf("Created migration: %s\n", path)
			return nil
		},
	}
	createCmd.Flags().StringVar(&migrationsDir, "dir", "internal/db/migrations", "Directory containing migration files")
	migrateCmd.AddCommand(createCmd)

	return migrateCmd
}

func parseStrategy(s string) int {
	switch s {
	case "local":
		return 1
	case "remote":
		return 2
	default:
		return 0
	}
}

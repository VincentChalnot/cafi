package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/config"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/download"
	"github.com/VincentChalnot/cafi/internal/httpapi"
	"github.com/VincentChalnot/cafi/internal/markers"
	"github.com/VincentChalnot/cafi/internal/webauth"
	"github.com/spf13/cobra"
)

func newLogger(level string) *slog.Logger {
	var l slog.Level
	if err := l.UnmarshalText([]byte(strings.ToUpper(level))); err != nil {
		l = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}

// newHTTPServer builds the HTTP API server. It refuses to start without a
// valid CAFI_JWT_SECRET.
func newHTTPServer(cfg *config.Config, database *db.DB, opts ...func(*httpapi.Config)) (*http.Server, error) {
	verifier, err := webauth.NewVerifier(database, cfg.JWTSecret)
	if err != nil {
		return nil, fmt.Errorf("the HTTP API cannot start: %w", err)
	}
	settings, err := authn.LoadConfig(cfg.AuthFile, nil)
	if err != nil {
		return nil, fmt.Errorf("the HTTP API cannot start: %w", err)
	}
	logger := newLogger(cfg.LogLevel)
	hc := httpapi.Config{
		DB: database, Verifier: verifier, Logger: logger, CORSOrigins: cfg.CORSOrigins,
		ServerDirs: []string{cfg.StagingDir, cfg.PreviewsDir, os.TempDir()},
		Markers:    markerSet(database), Auth: authn.NewService(settings, database, logger), LogSensitive: cfg.LogSensitive,
	}
	if cfg.LogSensitive {
		logger.Warn("CAFI_LOG_SENSITIVE is on: internal errors are logged with their full text (queries, paths, file names, tokens); turn it off after debugging")
	}
	if hc.Auth.Enabled() {
		logger.Info("OIDC login enabled", "issuer", settings.OIDC.Issuer)
	}
	for _, o := range opts {
		o(&hc)
	}
	api := httpapi.New(hc)
	return &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}, nil
}

// downloadOptions gives the HTTP API the relay that the gRPC server attaches
// clients to: GET /api/v1/files/{id}/download and /availability need it.
func downloadOptions(r download.Service) func(*httpapi.Config) {
	return func(c *httpapi.Config) { c.Downloads = r }
}

func secretCmd() *cobra.Command {
	c := &cobra.Command{Use: "secret", Short: "Manage the JWT signing secret"}
	c.AddCommand(&cobra.Command{
		Use:   "generate",
		Short: "Print a random value suitable for CAFI_JWT_SECRET",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := webauth.GenerateSecret()
			if err != nil {
				return err
			}
			fmt.Println(s)
			return nil
		},
	})
	return c
}

func webtokenCmd() *cobra.Command {
	c := &cobra.Command{Use: "webtoken", Short: "Manage web (JWT) tokens for the HTTP API"}

	var name, ttlStr, scope string
	var narrow []string
	create := &cobra.Command{
		Use:   "create <username>",
		Short: "Issue a web token (printed once, not recoverable)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ttl, err := parseTTL(ttlStr)
			if err != nil {
				return err
			}
			if scope != "admin" && scope != "read" {
				return fmt.Errorf("--scope must be admin (reads and actions) or read (reads only)")
			}
			ctx := context.Background()
			database, pool, cfg, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			if err := webauth.ValidateSecret(cfg.JWTSecret); err != nil {
				return err
			}
			userID, err := database.GetUserID(ctx, args[0])
			if err != nil {
				return fmt.Errorf("user %q not found: %w", args[0], err)
			}
			jwt, t, err := webauth.Issue(ctx, database, cfg.JWTSecret, userID, name, scope, ttl, time.Now())
			if err != nil {
				return fmt.Errorf("issuing token: %w", err)
			}
			if len(narrow) > 0 {
				var ns []authz.Narrow
				for _, spec := range narrow {
					n, err := parseNarrow(ctx, database, args[0], spec)
					if err != nil {
						return err
					}
					ns = append(ns, n)
				}
				if err := database.SetWebTokenNarrow(ctx, t.ID, ns); err != nil {
					return fmt.Errorf("narrowing the token: %w", err)
				}
			}
			cliAudit(ctx, database, "token_created", 0, map[string]any{"kind": "web", "name": t.Name, "user": args[0], "scope": scope, "narrowed": len(narrow) > 0})
			fmt.Fprintf(os.Stderr, "Web token %q created for %s (expires %s). It is shown once:\n", t.Name, args[0], t.ExpiresAt.UTC().Format(time.RFC3339))
			fmt.Println(jwt)
			return nil
		},
	}
	create.Flags().StringVar(&name, "name", "browser", "Name of the token")
	create.Flags().StringVar(&ttlStr, "ttl", "90d", "Lifetime (e.g. 90d, 12h)")
	create.Flags().StringArrayVar(&narrow, "narrow", nil, "Restrict the token to SOURCE[:PATH]:PERM,PERM… (repeatable): a token can only reduce what its user has")
	create.Flags().StringVar(&scope, "scope", "admin", "admin (reads and actions: corrections, priorities, taxonomy) or read (reads only)")

	list := &cobra.Command{
		Use:   "list",
		Short: "List web tokens",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			tokens, err := database.ListWebTokens(ctx)
			if err != nil {
				return err
			}
			tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "USER\tNAME\tJTI\tEXPIRES\tSTATUS\tLAST USED")
			for _, t := range tokens {
				status := "active"
				switch {
				case t.RevokedAt != nil:
					status = "revoked"
				case time.Now().After(t.ExpiresAt):
					status = "expired"
				}
				last := "never"
				if t.LastUsedAt != nil {
					last = t.LastUsedAt.UTC().Format(time.RFC3339)
				}
				_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", t.Username, t.Name, t.JTI, t.ExpiresAt.UTC().Format(time.RFC3339), status, last)
			}
			return tw.Flush()
		},
	}

	revoke := &cobra.Command{
		Use:   "revoke <username> <name>",
		Short: "Revoke a web token (effective within 60 s, no restart needed)",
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
				return fmt.Errorf("user %q not found: %w", args[0], err)
			}
			if err := database.RevokeWebToken(ctx, userID, args[1]); err != nil {
				return err
			}
			cliAudit(ctx, database, "token_revoked", 0, map[string]any{"kind": "web", "name": args[1], "user": args[0]})
			fmt.Printf("Web token %q of %s revoked\n", args[1], args[0])
			return nil
		},
	}
	c.AddCommand(create, list, revoke)
	return c
}

// parseTTL accepts Go durations plus a "d" (days) suffix.
func parseTTL(s string) (time.Duration, error) {
	if strings.HasSuffix(s, "d") {
		var days int
		if _, err := fmt.Sscanf(strings.TrimSuffix(s, "d"), "%d", &days); err != nil || days <= 0 {
			return 0, fmt.Errorf("invalid --ttl %q", s)
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid --ttl %q", s)
	}
	return d, nil
}

func foldersCmd() *cobra.Command {
	c := &cobra.Command{Use: "folders", Short: "Maintain the folder statistics"}
	var source, owner string
	rebuild := &cobra.Command{
		Use:   "rebuild",
		Short: "Recompute folders and their statistics from the indexed paths",
		Long: `Recompute the folders table (direct and recursive file counts and sizes, MIME
distribution, mtime range, project markers) of every source, or of --source.

Folders are maintained automatically after each sync session, and a database
populated before they existed is backfilled when the server starts. Run this
command to force a rebuild: after changing the marker table, or to backfill
without restarting the server. It is idempotent and safe to run while the
server is up.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			ids, err := sourceIDs(ctx, database, source, owner)
			if err != nil {
				return err
			}
			for _, id := range ids {
				start := time.Now()
				n, err := database.RebuildFolders(ctx, id)
				if err != nil {
					return err
				}
				fmt.Printf("source %d: %d folders in %s\n", id, n, time.Since(start).Round(time.Millisecond))
			}
			return nil
		},
	}
	rebuild.Flags().StringVar(&source, "source", "", "Only the source with this code")
	rebuild.Flags().StringVar(&owner, "owner", "", "Username of the owner: needed when several users have a source with this code (without --source: only this user's sources)")
	c.AddCommand(rebuild)
	return c
}

// markerSet is the marker table the folders are computed with (the default one
// when the database handle does not carry one).
func markerSet(database *db.DB) *markers.Set {
	if database == nil || database.Markers == nil {
		return markers.Default()
	}
	return database.Markers
}

// parseNarrow reads "source:path:perm,perm" (the path may be empty: "home::browse").
func parseNarrow(ctx context.Context, database *db.DB, user, spec string) (authz.Narrow, error) {
	parts := strings.SplitN(spec, ":", 3)
	if len(parts) == 2 {
		parts = []string{parts[0], "", parts[1]}
	}
	if len(parts) != 3 {
		return authz.Narrow{}, fmt.Errorf("--narrow %q: want SOURCE[:PATH]:PERM,PERM", spec)
	}
	sid, err := database.ResolveSource(ctx, parts[0], user)
	if err != nil {
		return authz.Narrow{}, fmt.Errorf("--narrow %q: %w", spec, err)
	}
	n := authz.Narrow{SourceID: sid, Prefix: authz.Clean(parts[1])}
	for _, p := range strings.Split(parts[2], ",") {
		perm, err := authz.ParsePerm(p)
		if err != nil {
			return authz.Narrow{}, fmt.Errorf("--narrow %q: %w", spec, err)
		}
		n.Perms = append(n.Perms, perm)
	}
	return n, nil
}

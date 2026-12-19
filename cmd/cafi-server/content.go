package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/VincentChalnot/cafi/internal/config"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/indexer"
	"github.com/VincentChalnot/cafi/internal/processors"
	"github.com/VincentChalnot/cafi/internal/staging"
	"github.com/spf13/cobra"
)

// newIndexer builds content indexation from the configuration: nil (and no
// error) when CAFI_PROCESSORS_FILE is not set, which disables it. Only the server
// recovers abandoned files; index run must not consume or erase staged work.
//
// store is the staging store the server already opened (downloads share its
// quota); nil opens one, as the administrative commands do.
func newIndexer(cfg *config.Config, database *db.DB, pv indexer.PreviewMaker, store *staging.Transient, admin bool) (*indexer.Service, error) {
	if cfg.ProcessorsFile == "" {
		return nil, nil
	}
	pc, err := processors.Load(cfg.ProcessorsFile)
	if err != nil {
		return nil, err
	}
	if store == nil {
		open := staging.Open
		if admin {
			open = staging.OpenAdmin
		}
		if store, err = open(cfg.StagingDir, cfg.StagingMaxBytes); err != nil {
			return nil, err
		}
		configureStaging(cfg, store)
	}
	exe, _ := os.Executable()
	svc, err := indexer.New(indexer.Options{
		DB: database, Config: pc, Staging: store, Previews: pv, Workers: cfg.IndexWorkers, Imported: indexer.DBImported{DB: database},
		WorkDir: store.WorkDir(), SandboxExe: exe, MaxBlobSize: cfg.MaxBlobSize, Logger: newLogger(cfg.LogLevel),
		LocalOnly: admin, TransferGroup: cfg.TransferGroup, TransferWindow: cfg.TransferWindow,
	})
	if err != nil {
		_ = store.Close()
	}
	return svc, err
}

func loadProcessors(cfg *config.Config) (*processors.Config, error) {
	if cfg.ProcessorsFile == "" {
		return nil, fmt.Errorf("CAFI_PROCESSORS_FILE is not set")
	}
	return processors.Load(cfg.ProcessorsFile)
}

func processorsCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "processors", Short: "Inspect the content processors (CAFI_PROCESSORS_FILE)"}
	cmd.AddCommand(&cobra.Command{
		Use:   "list",
		Short: "List the processors, whether their tool is installed, and the content policy",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.LoadWithoutDatabase()
			if err != nil {
				return err
			}
			pc, err := loadProcessors(cfg)
			if err != nil {
				return err
			}
			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			_, _ = fmt.Fprintln(w, "PRIORITY\tCODE\tENABLED\tTOOL\tMATCHES\tCONFIG")
			for _, p := range pc.Enabled() {
				printProcessor(w, p)
			}
			for i := range pc.Processors {
				if !pc.Processors[i].IsEnabled() {
					printProcessor(w, &pc.Processors[i])
				}
			}
			_ = w.Flush()
			out := cmd.OutOrStdout()
			_, _ = fmt.Fprintf(out, "\nskip projects: %v   skip paths: %v   text layer: at least %d characters\n",
				pc.Content.Projects(), pc.Content.SkipPaths, pc.Content.MinTextChars)
			_, _ = fmt.Fprintf(out, "pull per session: %d concurrent, %d transfers, %d bytes, %s\n",
				pc.Pull.Concurrency, pc.Pull.MaxTransfers, int64(pc.Pull.MaxBytes), time.Duration(pc.Pull.MaxDuration))
			return nil
		},
	})
	cmd.AddCommand(&cobra.Command{
		Use:   "test <file>",
		Short: "Run the processors that match a file and show what they extract (no database)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.LoadWithoutDatabase()
			if err != nil {
				return err
			}
			pc, err := loadProcessors(cfg)
			if err != nil {
				return err
			}
			return testProcessors(cmd.Context(), cmd.OutOrStdout(), pc, args[0])
		},
	})
	return cmd
}

func printProcessor(w *tabwriter.Writer, p *processors.Processor) {
	tool := "builtin:" + p.Builtin
	if p.Builtin == "" {
		tool = p.Command[0]
		if _, err := lookPath(p.Command[0]); err != nil {
			tool += " (NOT FOUND)"
		}
	}
	matches := append(append([]string{}, p.MatchMIME...), p.MatchExtension...)
	var conds []string
	if len(p.SkipIfContentFrom) > 0 {
		conds = append(conds, "skip if text from "+strings.Join(p.SkipIfContentFrom, ","))
	}
	if len(p.SkipIfImported) > 0 {
		conds = append(conds, "skip if imported "+strings.Join(p.SkipIfImported, ","))
	}
	if len(p.SkipIfMetadata) > 0 {
		conds = append(conds, "skip if metadata "+strings.Join(p.SkipIfMetadata, ","))
	}
	_, _ = fmt.Fprintf(w, "%d\t%s\t%v\t%s\t%s\t%s\n", p.Priority, p.Code, p.IsEnabled(), tool, strings.Join(matches, " "),
		strings.Join(append(conds, "hash "+p.Hash()), "; "))
}

// testProcessors runs, in order, the processors that match a file, as the
// workers would (conditions that depend on the database are not evaluated).
func testProcessors(ctx context.Context, out interface{ Write([]byte) (int, error) }, pc *processors.Config, file string) error {
	info, err := os.Stat(file)
	if err != nil {
		return err
	}
	abs, err := filepath.Abs(file)
	if err != nil {
		return err
	}
	mime, err := detectMIME(abs)
	if err != nil {
		return err
	}
	subj := processors.Subject{MIME: mime, Size: info.Size(), Filename: filepath.Base(abs)}
	procs := pc.For(subj)
	_, _ = fmt.Fprintf(out, "%s: %s, %d bytes, %d matching processor(s)\n", abs, mime, info.Size(), len(procs))
	exe, _ := os.Executable()
	work, err := os.MkdirTemp("", "cafi-processors-test-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(work) }()
	r := &processors.Runner{Config: pc, WorkDir: work, SandboxExe: exe}
	defer r.Close()
	for _, p := range procs {
		res, err := r.Run(ctx, p, processors.Input{Path: abs, MIME: mime, Size: info.Size(), Filename: subj.Filename})
		switch {
		case err != nil:
			_, _ = fmt.Fprintf(out, "\n== %s: FAILED: %v\n", p.Code, err)
		default:
			_, _ = fmt.Fprintf(out, "\n== %s (%s): %d block(s), %d characters, %d metadata value(s)\n", p.Code, res.Duration.Round(time.Millisecond),
				len(res.Blocks), processors.Chars(res.Blocks), len(res.Metadata))
			for i, b := range res.Blocks {
				if i == 3 {
					_, _ = fmt.Fprintf(out, "   … %d more block(s)\n", len(res.Blocks)-3)
					break
				}
				_, _ = fmt.Fprintf(out, "   [%d %s] %s\n", b.Index, b.Kind, preview(b.Text))
			}
			keys := make([]string, 0, len(res.Metadata))
			vals := map[string]string{}
			for _, m := range res.Metadata {
				keys, vals[m.Key] = append(keys, m.Key), m.Value
			}
			sort.Strings(keys)
			for i, k := range keys {
				if i == 15 {
					_, _ = fmt.Fprintf(out, "   … %d more\n", len(keys)-15)
					break
				}
				_, _ = fmt.Fprintf(out, "   %s = %s\n", k, preview(vals[k]))
			}
		}
	}
	return nil
}

func preview(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > 200 {
		return string(r[:200]) + "…"
	}
	return s
}

func indexCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "index", Short: "Content indexation queue"}
	cmd.AddCommand(&cobra.Command{
		Use:   "status",
		Short: "Count the queue by status",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			counts, err := database.QueueCounts(ctx)
			if err != nil {
				return err
			}
			for _, st := range []string{db.QueuePending, db.QueueAwaitingSource, db.QueueStaging, db.QueueStaged, db.QueueProcessing, db.QueueDone, db.QueueFailed, db.QueueSkipped} {
				_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%-16s %d\n", st, counts[st])
			}
			return nil
		},
	})
	cmd.AddCommand(&cobra.Command{
		Use:   "run",
		Short: "With the server stopped, process pending local blobs without touching staged work",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			database, pool, cfg, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			svc, err := newIndexer(cfg, database, nil, nil, true)
			if err != nil {
				return err
			}
			if svc == nil {
				return fmt.Errorf("CAFI_PROCESSORS_FILE is not set")
			}
			defer func() { _ = svc.Close() }()
			svc.Sweep(ctx)
			n, err := svc.DrainLocal(ctx)
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "processed %d blob(s)\n", n)
			return err
		},
	})
	return cmd
}

func reindexCmd() *cobra.Command {
	var code string
	var stale, dryRun bool
	cmd := &cobra.Command{
		Use:   "reindex",
		Short: "Run a processor again on the blobs it already processed (explicit: remote blobs are pulled again)",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			database, pool, cfg, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			pc, err := loadProcessors(cfg)
			if err != nil {
				return err
			}
			var p *processors.Processor
			for i := range pc.Processors {
				if pc.Processors[i].Code == code {
					p = &pc.Processors[i]
				}
			}
			if p == nil {
				return fmt.Errorf("no processor %q in %s", code, cfg.ProcessorsFile)
			}
			n, err := database.Reindex(ctx, code, p.Hash(), stale, dryRun)
			if err != nil {
				return err
			}
			verb := "queued again"
			if dryRun {
				verb = "would be queued again"
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%d blob(s) %s for %s (every processor that applies runs again on them)\n", n, verb, code)
			return nil
		},
	}
	cmd.Flags().StringVar(&code, "processor", "", "Processor code (required)")
	cmd.Flags().BoolVar(&stale, "stale", false, "Only the blobs whose results come from another configuration of the processor")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Only count")
	_ = cmd.MarkFlagRequired("processor")
	return cmd
}

// configureStaging applies the resume and reserve settings to a staging store:
// how long the groups of an interrupted pull are kept, and the part of the
// quota that only downloads may use (never more than a quarter of it).
func configureStaging(cfg *config.Config, store *staging.Transient) {
	reserve := cfg.DownloadReserve
	if cfg.StagingMaxBytes > 0 {
		reserve = min(reserve, cfg.StagingMaxBytes/4)
	}
	store.SetResume(cfg.TransferResumeTTL, reserve)
}

package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"time"

	"github.com/spf13/cobra"

	"github.com/VincentChalnot/cafi/internal/config"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/httpapi"
	"github.com/VincentChalnot/cafi/internal/tidy"
)

// newTidyStore builds the tidy plan store: the layout (CAFI_TIDY_FILE) and the subtrees the content
// policy leaves to Immich (skip_paths of CAFI_PROCESSORS_FILE), which a plan never touches.
func newTidyStore(cfg *config.Config, database *db.DB) (*tidy.Store, error) {
	layout, err := tidy.LoadLayout(cfg.TidyFile)
	if err != nil {
		return nil, err
	}
	var skip []string
	if cfg.ProcessorsFile != "" {
		pc, err := loadProcessors(cfg)
		if err != nil {
			return nil, err
		}
		skip = pc.Content.SkipPaths
	}
	return tidy.NewStore(database, layout, skip), nil
}

func tidyOptions(store *tidy.Store) []func(*httpapi.Config) {
	return []func(*httpapi.Config){func(c *httpapi.Config) { c.Tidy = store }}
}

// sweepTidy flags the plan operations a rebuilt source made stale; with record it notes the count on
// the rescan that was just logged.
func sweepTidy(ctx context.Context, store *tidy.Store, database *db.DB, sourceID int, record bool) {
	if store == nil {
		return
	}
	n, err := store.SweepAll(ctx)
	if err != nil {
		log.Printf("tidy: sweeping the plans after source %d: %v", sourceID, err)
		return
	}
	if n > 0 {
		log.Printf("tidy: %d operation(s) became stale after source %d changed", n, sourceID)
	}
	if !record {
		return
	}
	if err := database.RecordTidyStale(ctx, sourceID, n); err != nil {
		log.Printf("tidy: recording the staleness of source %d: %v", sourceID, err)
	}
}

// runTidySweeps sweeps the plans periodically: a decision or a taxonomy change outside any rescan
// makes operations stale too.
func runTidySweeps(ctx context.Context, store *tidy.Store, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := store.SweepAll(ctx); err != nil {
				log.Printf("tidy: periodic sweep: %v", err)
			}
		}
	}
}

func tidyCmd() *cobra.Command {
	c := &cobra.Command{Use: "tidy", Short: "Tidy plans: proposed moves, reviewed and approved, never executed (spec 09)"}
	plan := &cobra.Command{Use: "plan", Short: "Create, inspect, regenerate and export plans (counts only: paths stay in the API)"}
	c.AddCommand(plan)

	open := func(ctx context.Context, user string) (*db.DB, *tidy.Store, int, func(), error) {
		database, pool, cfg, err := initDB(ctx)
		if err != nil {
			return nil, nil, 0, nil, err
		}
		store, err := newTidyStore(cfg, database)
		if err != nil {
			pool.Close()
			return nil, nil, 0, nil, err
		}
		uid := 0
		if user != "" {
			if uid, err = database.GetUserID(ctx, user); err != nil {
				pool.Close()
				return nil, nil, 0, nil, fmt.Errorf("no user %q", user)
			}
		}
		return database, store, uid, pool.Close, nil
	}

	var user, name, path, kinds string
	var sources []string
	create := &cobra.Command{
		Use:   "create --user NAME --name TITLE [--source CODE]... [--path PREFIX] [--kind project|thematic_block]",
		Short: "Create a plan and run the proposer over its scope",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if user == "" || name == "" {
				return fmt.Errorf("--user and --name are required")
			}
			ctx := context.Background()
			database, store, uid, closeDB, err := open(ctx, user)
			if err != nil {
				return err
			}
			defer closeDB()
			sc, err := database.LoadScope(ctx, uid, nil, false)
			if err != nil {
				return err
			}
			req := tidy.CreateRequest{Name: name, Sources: sources, PathPrefix: path}
			if kinds != "" {
				req.Kinds = []string{kinds}
			}
			p, ch, err := store.CreatePlan(ctx, sc, uid, req)
			if err != nil {
				return err
			}
			fmt.Printf("plan %d created: %d operation(s) proposed\n", p.ID, ch.Added)
			printSkipped(ch.Skipped, ch.Waiting)
			return nil
		},
	}
	create.Flags().StringVar(&user, "user", "", "the user the plan belongs to (their grants apply)")
	create.Flags().StringVar(&name, "name", "", "plan name")
	create.Flags().StringArrayVar(&sources, "source", nil, "source code (default: every source the user may plan on)")
	create.Flags().StringVar(&path, "path", "", "restrict to a folder prefix")
	create.Flags().StringVar(&kinds, "kind", "", "restrict to a verdict kind (project or thematic_block)")

	list := &cobra.Command{
		Use: "list --user NAME", Short: "List the plans a user may see", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, store, uid, closeDB, err := open(ctx, user)
			if err != nil {
				return err
			}
			defer closeDB()
			sc, err := database.LoadScope(ctx, uid, nil, false)
			if err != nil {
				return err
			}
			plans, err := store.ListPlans(ctx, sc)
			if err != nil {
				return err
			}
			for _, p := range plans {
				fmt.Printf("%5d  %-9s %-24s ops %d, blocked %d, stale %d, to move %d B, to quarantine %d B\n",
					p.ID, p.Status, p.Name, p.Summary.Operations, p.Summary.Blocked, p.Summary.Stale, p.Summary.BytesToMove, p.Summary.BytesQuarantine)
			}
			return nil
		},
	}
	list.Flags().StringVar(&user, "user", "", "the user whose grants apply")

	show := &cobra.Command{
		Use: "show <id> --user NAME", Short: "Show a plan's counts", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil {
				return fmt.Errorf("plan id must be a number")
			}
			ctx := context.Background()
			database, store, uid, closeDB, err := open(ctx, user)
			if err != nil {
				return err
			}
			defer closeDB()
			sc, err := database.LoadScope(ctx, uid, nil, false)
			if err != nil {
				return err
			}
			p, err := store.Overview(ctx, sc, id)
			if err != nil {
				return err
			}
			fmt.Printf("plan %d %q (%s), generation %d, layout %s, taxonomy %s\n", p.ID, p.Name, p.Status, p.Generation, p.LayoutHash, p.TaxonomyVer)
			kinds := make([]string, 0, len(p.Summary.ByKind))
			for k := range p.Summary.ByKind {
				kinds = append(kinds, k)
			}
			sort.Strings(kinds)
			for _, k := range kinds {
				fmt.Printf("  %-17s %v\n", k, p.Summary.ByKind[k])
			}
			fmt.Printf("blocked %d, stale %d, to move %d B, to quarantine %d B\n", p.Summary.Blocked, p.Summary.Stale, p.Summary.BytesToMove, p.Summary.BytesQuarantine)
			w := 0
			if p.Summary.Waiting != nil {
				w = *p.Summary.Waiting
			}
			printSkipped(p.Summary.Skipped, w)
			return nil
		},
	}
	show.Flags().StringVar(&user, "user", "", "the user whose grants apply")

	regen := &cobra.Command{
		Use: "regenerate <id> --user NAME", Short: "Rerun the proposer and a staleness sweep", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil {
				return fmt.Errorf("plan id must be a number")
			}
			ctx := context.Background()
			database, store, uid, closeDB, err := open(ctx, user)
			if err != nil {
				return err
			}
			defer closeDB()
			sc, err := database.LoadScope(ctx, uid, nil, false)
			if err != nil {
				return err
			}
			ch, err := store.Regenerate(ctx, sc, uid, id)
			if err != nil {
				return err
			}
			fmt.Printf("generation %d: %d added, %d unchanged, %d retargeted, %d revalidated, %d stale\n", ch.Generation, ch.Added, ch.Unchanged, ch.Retargeted, ch.Revalidated, ch.Stale)
			return nil
		},
	}
	regen.Flags().StringVar(&user, "user", "", "the user whose grants apply")

	var rev int
	var md bool
	export := &cobra.Command{
		Use: "export <id> --rev N --user NAME [--md]", Short: "Write an approved revision to stdout (JSON, or the Markdown dry-run with --md)", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil || rev < 1 {
				return fmt.Errorf("plan id and --rev must be numbers")
			}
			ctx := context.Background()
			database, store, uid, closeDB, err := open(ctx, user)
			if err != nil {
				return err
			}
			defer closeDB()
			sc, err := database.LoadScope(ctx, uid, nil, false)
			if err != nil {
				return err
			}
			r, err := store.GetRevision(ctx, sc, id, rev)
			if err != nil {
				return err
			}
			if r.Partial {
				return fmt.Errorf("this user does not see every operation of the revision")
			}
			if r.ReviewOnly && !md {
				return fmt.Errorf("this revision was approved before revisions carried their verification basis: it is review-only (use --md)")
			}
			if md {
				_, err = os.Stdout.Write(tidy.RenderMarkdown(r))
				return err
			}
			_, err = os.Stdout.Write(tidy.RenderJSON(r))
			return err
		},
	}
	export.Flags().StringVar(&user, "user", "", "the user whose grants apply")
	export.Flags().IntVar(&rev, "rev", 0, "revision number")
	export.Flags().BoolVar(&md, "md", false, "the readable dry-run instead of JSON")

	plan.AddCommand(create, list, show, regen, export)
	return c
}

func printSkipped(skipped map[string]int, waiting int) {
	keys := make([]string, 0, len(skipped))
	for k := range skipped {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("  left alone, %s: %d\n", k, skipped[k])
	}
	if waiting > 0 {
		fmt.Printf("  %d folder(s) wait for a validated theme category\n", waiting)
	}
}

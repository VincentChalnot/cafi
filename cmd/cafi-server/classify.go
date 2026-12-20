package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"sort"
	"strconv"
	"text/tabwriter"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/config"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/embed"
	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/httpapi"
	"github.com/VincentChalnot/cafi/internal/llm"
	"github.com/VincentChalnot/cafi/internal/tidy"
	"github.com/spf13/cobra"
)

// newClassifier builds the classification service from CAFI_AI_FILE. promptsDir,
// when set, replaces [llm] prompts_dir for this run.
func newClassifier(ctx context.Context, cfg *config.Config, database *db.DB, promptsDir string) (*classify.Service, *aiconfig.Config, error) {
	ai, err := loadAI(cfg)
	if err != nil {
		return nil, nil, err
	}
	if ai == nil || !ai.LLM.On() {
		return nil, nil, fmt.Errorf("CAFI_AI_FILE is not set, or [llm] is not configured: classification needs an LLM endpoint")
	}
	if promptsDir != "" {
		ai.LLM.PromptsDir = promptsDir
	}
	emb, _, err := newEmbedService(ctx, cfg, database)
	if err != nil {
		return nil, nil, err
	}
	var e classify.Embedder
	if emb != nil {
		e = emb
	}
	svc, err := classify.New(database, llm.New(ai.LLM, aiconfig.LLMKey()), e, ai, newLogger(cfg.LogLevel))
	return svc, ai, err
}

// startClassifier runs the workers when [classify] run is true; nil otherwise.
func startClassifier(ctx context.Context, cfg *config.Config, database *db.DB) (*classify.Service, error) {
	ai, err := loadAI(cfg)
	if err != nil || ai == nil || !ai.LLM.On() || !ai.Classify.Run {
		return nil, err
	}
	svc, _, err := newClassifier(ctx, cfg, database, "")
	if err != nil {
		return nil, err
	}
	if err := svc.Start(ctx); err != nil {
		return nil, err
	}
	log.Printf("Classification enabled (%s, prompts %s / %s)", ai.LLM.Endpoint, svc.Prompts.Folder.Version, svc.Prompts.Files.Version)
	return svc, nil
}

// reviewOptions wires the human side of classification into the HTTP API: the
// curator (corrections, validation, taxonomy) with the embedder when there is
// one, whether a model endpoint is configured, and the local workers' wake-up.
func reviewOptions(cfg *config.Config, database *db.DB, emb *embed.Service, workers *classify.Service) ([]func(*httpapi.Config), *classify.Curator, error) {
	ai, err := loadAI(cfg)
	if err != nil {
		return nil, nil, err
	}
	llmOn := ai != nil && ai.LLM.On()
	cur, err := newCurator(cfg, ai, database, emb)
	if err != nil {
		return nil, nil, err
	}
	return []func(*httpapi.Config){func(c *httpapi.Config) {
		c.Curator, c.LLMConfigured = cur, llmOn
		if workers != nil {
			c.ClassifierWake = workers.Wake
		}
	}}, cur, nil
}

// newCurator builds the curator from the AI configuration (defaults when there is none).
func newCurator(cfg *config.Config, ai *aiconfig.Config, database *db.DB, emb *embed.Service) (*classify.Curator, error) {
	if ai == nil {
		d, err := aiconfig.Parse(nil, "defaults")
		if err != nil {
			return nil, err
		}
		ai = d
	}
	var e classify.Embedder
	if emb != nil {
		e = emb
	}
	return classify.NewCurator(database, e, ai.Classify, newLogger(cfg.LogLevel))
}

// rescanHook runs after the folders of a source were recomputed by a sync
// session: what changed since it was classified goes back in the queue.
func rescanHook(cur *classify.Curator, workers *classify.Service, plans *tidy.Store, database *db.DB) func(ctx context.Context, sourceID int) error {
	return func(ctx context.Context, sourceID int) error {
		rep, err := cur.Rescan(ctx, sourceID)
		if err != nil {
			log.Printf("rescan: source %d: %v", sourceID, err)
		}
		// Tidy plans rest on the folders that were just recomputed, whatever the rescan did.
		sweepTidy(ctx, plans, database, sourceID, err == nil && !rep.Skipped)
		if err != nil || rep.Skipped {
			return err
		}
		log.Printf("rescan: source %d: %d folder(s) changed, %d queued for classification, %d human decision(s) flagged to review", sourceID, rep.Changed, rep.Requeued, rep.Flagged)
		if rep.Requeued > 0 && workers != nil {
			workers.Wake()
		}
		return nil
	}
}

func sourceID(ctx context.Context, database *db.DB, code, owner string) (int, error) {
	if code == "" {
		return 0, fmt.Errorf("--source is required")
	}
	return database.ResolveSource(ctx, code, owner)
}

func classifyCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "classify",
		Short: "Classify folders (project, thematic block, mixed) with the LLM: queue, corrections, prompts, evaluation, themes",
	}
	var source, owner, prefix, promptsDir string
	var noWait bool
	root.PersistentFlags().StringVar(&owner, "owner", "", "Username of the owner of the source or taxonomy: needed when several users have a source with this code (default: the only owner)")

	// run opens the database and the service, then calls f.
	with := func(f func(ctx context.Context, out io.Writer, database *db.DB, svc *classify.Service, ai *aiconfig.Config) error) func(*cobra.Command, []string) error {
		return func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			database, pool, cfg, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			svc, ai, err := newClassifier(ctx, cfg, database, promptsDir)
			if err != nil {
				return err
			}
			return f(ctx, cmd.OutOrStdout(), database, svc, ai)
		}
	}
	// plain opens the database only (no LLM needed).
	plain := func(f func(ctx context.Context, out io.Writer, database *db.DB) error) func(*cobra.Command, []string) error {
		return func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			return f(ctx, cmd.OutOrStdout(), database)
		}
	}

	enqueue := &cobra.Command{
		Use:   "enqueue",
		Short: "Queue the folders of a source (or of a subtree) for classification; the model is only asked for what it has not answered",
	}
	var force bool
	enqueue.RunE = plain(func(ctx context.Context, out io.Writer, database *db.DB) error {
		ids, err := sourceIDs(ctx, database, source, owner)
		if err != nil {
			return err
		}
		for _, id := range ids {
			n, err := database.EnqueueClassification(ctx, id, prefix, force)
			if err != nil {
				return err
			}
			_, _ = fmt.Fprintf(out, "source %d: %d folder(s) queued\n", id, n)
		}
		return nil
	})
	enqueue.Flags().StringVar(&source, "source", "", "Source code (default: every source)")
	enqueue.Flags().StringVar(&prefix, "path", "", "Only this folder and below")
	enqueue.Flags().BoolVar(&force, "force", false, "Queue folders that are already done")

	run := &cobra.Command{
		Use:   "run",
		Short: "Work the queue in the foreground, bottom-up; an absent endpoint is waited for (every poll interval) unless --no-wait",
	}
	run.RunE = with(func(ctx context.Context, out io.Writer, database *db.DB, svc *classify.Service, ai *aiconfig.Config) error {
		if n, err := database.ResetClassificationsInFlight(ctx); err == nil && n > 0 {
			_, _ = fmt.Fprintf(out, "%d folder(s) were in flight, put back\n", n)
		}
		n, err := svc.Drain(ctx, !noWait)
		_, _ = fmt.Fprintf(out, "%d folder(s) classified\n", n)
		return err
	})
	run.Flags().BoolVar(&noWait, "no-wait", false, "Stop with an error when the endpoint is unavailable")
	run.Flags().StringVar(&promptsDir, "prompts-dir", "", "Prompt override directory for this run (instead of [llm] prompts_dir)")

	status := &cobra.Command{Use: "status", Short: "The queue, the decisions, and the folders to review"}
	status.RunE = plain(func(ctx context.Context, out io.Writer, database *db.DB) error {
		counts, err := database.ClassifyCounts(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
		for _, s := range []string{db.ClassifyPending, db.ClassifyProcessing, db.ClassifyDone, db.ClassifySkipped, db.ClassifyFailed} {
			_, _ = fmt.Fprintf(tw, "queue %s\t%d\n", s, counts[s])
		}
		rows, err := database.Pool.Query(ctx, `SELECT source, kind, needs_review, count(*) FROM current_decisions GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var src, kind string
			var review bool
			var n int64
			if err := rows.Scan(&src, &kind, &review, &n); err != nil {
				return err
			}
			mark := ""
			if review {
				mark = " (to review)"
			}
			_, _ = fmt.Fprintf(tw, "decision %s / %s%s\t%d\n", src, kind, mark, n)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		return tw.Flush()
	})

	prio := &cobra.Command{Use: "prioritize", Short: "Classify a subtree first (the folders below it, then it, ahead of the rest)"}
	var priority int
	prio.RunE = plain(func(ctx context.Context, out io.Writer, database *db.DB) error {
		id, err := sourceID(ctx, database, source, owner)
		if err != nil {
			return err
		}
		n, err := database.PrioritizeSubtree(ctx, id, prefix, priority)
		_, _ = fmt.Fprintf(out, "%d queued folder(s) at priority %d\n", n, priority)
		return err
	})
	prio.Flags().StringVar(&source, "source", "", "Source code")
	prio.Flags().StringVar(&prefix, "path", "", "Folder (and below)")
	prio.Flags().IntVar(&priority, "priority", 10, "Priority (default 100 for the rest; lower goes first)")

	correct := &cobra.Command{Use: "correct", Short: "Record a human decision on a folder: it wins over every other and becomes a few-shot example"}
	var kind, theme, note string
	correct.RunE = with(func(ctx context.Context, out io.Writer, database *db.DB, svc *classify.Service, ai *aiconfig.Config) error {
		id, err := sourceID(ctx, database, source, owner)
		if err != nil {
			return err
		}
		owner, err := database.SourceOwner(ctx, id)
		if err != nil {
			return err
		}
		did, err := svc.Correct(ctx, owner, id, db.NodeFolder, prefix, kind, theme, note)
		if err == nil {
			_, _ = fmt.Fprintf(out, "decision %d recorded\n", did)
		}
		return err
	})
	correct.Flags().StringVar(&source, "source", "", "Source code")
	correct.Flags().StringVar(&prefix, "path", "", "Folder path")
	correct.Flags().StringVar(&kind, "kind", "", "project, thematic_block or mixed")
	correct.Flags().StringVar(&theme, "theme", "", "Theme, in French (empty for mixed)")
	correct.Flags().StringVar(&note, "note", "", "Why")

	reclass := &cobra.Command{
		Use:   "reclassify",
		Short: "Classify a subtree again, e.g. with another prompt; the earlier decisions stay on record (see compare)",
	}
	reclass.RunE = with(func(ctx context.Context, out io.Writer, database *db.DB, svc *classify.Service, ai *aiconfig.Config) error {
		id, err := sourceID(ctx, database, source, owner)
		if err != nil {
			return err
		}
		n, err := svc.Reclassify(ctx, id, prefix)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "%d folder(s) queued; prompt %s\n", n, svc.Prompts.Folder.Version)
		if noWait {
			return nil
		}
		done, err := svc.Drain(ctx, true)
		_, _ = fmt.Fprintf(out, "%d folder(s) classified\n", done)
		return err
	})
	reclass.Flags().StringVar(&source, "source", "", "Source code")
	reclass.Flags().StringVar(&prefix, "path", "", "Subtree to classify again (default: the whole source)")
	reclass.Flags().StringVar(&promptsDir, "prompts-dir", "", "Prompt override directory for this run")
	reclass.Flags().BoolVar(&noWait, "no-run", false, "Only queue; run later with \"classify run\" (same --prompts-dir)")

	compare := &cobra.Command{Use: "compare", Short: "Compare the verdicts of two prompt versions on the same subtree"}
	var va, vb string
	compare.RunE = with(func(ctx context.Context, out io.Writer, database *db.DB, svc *classify.Service, ai *aiconfig.Config) error {
		id, err := sourceID(ctx, database, source, owner)
		if err != nil {
			return err
		}
		if va == "" || vb == "" {
			vs, err := database.PromptVersions(ctx, id)
			if err != nil {
				return err
			}
			var names []string
			for v := range vs {
				names = append(names, v)
			}
			sort.Strings(names)
			_, _ = fmt.Fprintln(out, "prompt versions with decisions on this source:")
			for _, v := range names {
				_, _ = fmt.Fprintf(out, "  %s  (%d decisions)\n", v, vs[v])
			}
			return fmt.Errorf("give --a and --b")
		}
		c, err := svc.Compare(ctx, id, prefix, va, vb)
		if err != nil {
			return err
		}
		c.Print(out, 30)
		return nil
	})
	compare.Flags().StringVar(&source, "source", "", "Source code")
	compare.Flags().StringVar(&prefix, "path", "", "Subtree (default: the whole source)")
	compare.Flags().StringVar(&va, "a", "", "First prompt version")
	compare.Flags().StringVar(&vb, "b", "", "Second prompt version")
	compare.Flags().StringVar(&promptsDir, "prompts-dir", "", "Prompt override directory (to resolve themes)")

	prompts := &cobra.Command{Use: "prompts", Short: "The prompts in use, with their versions and where they come from"}
	prompts.RunE = func(cmd *cobra.Command, args []string) error {
		dir := promptsDir
		if dir == "" {
			if cfg, err := config.Load(); err == nil {
				if ai, err := loadAI(cfg); err == nil && ai != nil {
					dir = ai.LLM.PromptsDir
				}
			}
		}
		ps, err := classify.LoadPrompts(dir)
		if err != nil {
			return err
		}
		for _, p := range []classify.Prompt{ps.Folder, ps.Files} {
			src := "built in"
			if p.Override != "" {
				src = p.Override
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%-8s %-24s %s\n", p.Name, p.Version, src)
		}
		return nil
	}
	prompts.Flags().StringVar(&promptsDir, "prompts-dir", "", "Prompt override directory")

	summary := &cobra.Command{Use: "summary", Short: "Print what the model would see for a folder (no request is made)"}
	summary.RunE = with(func(ctx context.Context, out io.Writer, database *db.DB, svc *classify.Service, ai *aiconfig.Config) error {
		id, err := sourceID(ctx, database, source, owner)
		if err != nil {
			return err
		}
		text, err := svc.Preview(ctx, id, prefix)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintln(out, text)
		return nil
	})
	summary.Flags().StringVar(&source, "source", "", "Source code")
	summary.Flags().StringVar(&prefix, "path", "", "Folder path")

	var manifestPath string
	eval := &cobra.Command{
		Use:   "eval",
		Short: "Score the decisions of a source against the manifest of the fixtures tree (confusion matrix on kind, theme agreement)",
	}
	eval.RunE = plain(func(ctx context.Context, out io.Writer, database *db.DB) error {
		id, err := sourceID(ctx, database, source, owner)
		if err != nil {
			return err
		}
		m, err := fixtures.LoadManifest(manifestPath)
		if err != nil {
			return err
		}
		ownerID, err := database.SourceOwner(ctx, id)
		if err != nil {
			return err
		}
		res, err := classify.LoadResolver(ctx, database, ownerID)
		if err != nil {
			return err
		}
		rep, err := classify.Evaluate(ctx, database, id, m, res)
		if err != nil {
			return err
		}
		rep.Print(out, 40)
		return nil
	})
	eval.Flags().StringVar(&source, "source", "", "Source code holding the fixtures tree")
	eval.Flags().StringVar(&manifestPath, "manifest", "", "manifest.json written by cafi-fixtures")
	_ = eval.MarkFlagRequired("manifest")

	rescan := &cobra.Command{
		Use:   "rescan",
		Short: "Recompute the folders of a source, then queue what changed since it was classified (this also runs by itself after a sync session)",
	}
	rescan.RunE = func(cmd *cobra.Command, args []string) error {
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
		cur, err := newCurator(cfg, ai, database, nil)
		if err != nil {
			return err
		}
		ids, err := sourceIDs(ctx, database, source, owner)
		if err != nil {
			return err
		}
		out := cmd.OutOrStdout()
		for _, id := range ids {
			if _, err := database.RebuildFolders(ctx, id); err != nil {
				return err
			}
			rep, err := cur.Rescan(ctx, id)
			if err != nil {
				return err
			}
			if rep.Skipped {
				_, _ = fmt.Fprintf(out, "source %d: never classified (or rescans are disabled): nothing to do\n", id)
				continue
			}
			_, _ = fmt.Fprintf(out, "source %d: %d folder(s) changed, %d queued for classification, %d human decision(s) flagged to review, %d folder(s) taken as the baseline\n",
				id, rep.Changed, rep.Requeued, rep.Flagged, rep.Baselined)
			for _, p := range rep.ChangedPaths {
				_, _ = fmt.Fprintf(out, "  changed: /%s\n", p)
			}
		}
		return nil
	}
	rescan.Flags().StringVar(&source, "source", "", "Source code (default: every source)")

	var check bool
	current := &cobra.Command{
		Use:   "rebuild-current",
		Short: "Recompute the stored current decision of every folder from the decisions history (it is derived; --check only counts the folders where it differs)",
	}
	current.RunE = plain(func(ctx context.Context, out io.Writer, database *db.DB) error {
		ids, err := sourceIDs(ctx, database, source, owner)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if check {
				n, err := database.FolderCurrentDecisionsDrift(ctx, id)
				if err != nil {
					return err
				}
				_, _ = fmt.Fprintf(out, "source %d: %d folder(s) whose stored decision differs from the history\n", id, n)
				continue
			}
			n, err := database.RebuildFolderCurrentDecisions(ctx, id)
			if err != nil {
				return err
			}
			_, _ = fmt.Fprintf(out, "source %d: %d folder(s) with a current decision\n", id, n)
		}
		return nil
	})
	current.Flags().StringVar(&source, "source", "", "Source code (default: every source)")
	current.Flags().BoolVar(&check, "check", false, "Only count the folders where the stored decision differs from the history; change nothing")

	root.AddCommand(enqueue, run, rescan, current, status, prio, correct, reclass, compare, prompts, summary, eval, taxonomyCmd(with, plain, &owner))
	return root
}

// sourceIDs is the source with this code, or with no code every source (of the
// owner, when one is given).
func sourceIDs(ctx context.Context, database *db.DB, code, owner string) ([]int, error) {
	if code == "" {
		return database.OwnerSourceIDs(ctx, owner)
	}
	id, err := sourceID(ctx, database, code, owner)
	return []int{id}, err
}

func taxonomyCmd(
	with func(func(context.Context, io.Writer, *db.DB, *classify.Service, *aiconfig.Config) error) func(*cobra.Command, []string) error,
	plain func(func(context.Context, io.Writer, *db.DB) error) func(*cobra.Command, []string) error,
	ownerFlag *string,
) *cobra.Command {
	tax := &cobra.Command{Use: "taxonomy", Short: "A user's theme categories: consolidate the labels by meaning, then validate, rename, merge or reject"}
	list := &cobra.Command{Use: "list", Short: "Categories with their synonyms"}
	list.RunE = plain(func(ctx context.Context, out io.Writer, database *db.DB) error {
		ownerID, err := database.TaxonomyOwner(ctx, *ownerFlag)
		if err != nil {
			return err
		}
		cats, loose, err := database.Taxonomy(ctx, ownerID)
		if err != nil {
			return err
		}
		for _, c := range cats {
			_, _ = fmt.Fprintf(out, "%4d  %-10s %s\n", c.ID, c.Status, c.Canonical)
			for _, l := range c.Labels {
				pin := ""
				if l.Pinned {
					pin = " (pinned)"
				}
				_, _ = fmt.Fprintf(out, "                 - %s%s\n", l.Display, pin)
			}
		}
		for _, l := range loose {
			_, _ = fmt.Fprintf(out, "      (none)     %s\n", l.Display)
		}
		return nil
	})
	cons := &cobra.Command{Use: "consolidate", Short: "Group the theme labels of the decisions into pending categories (needs the embedder)"}
	cons.RunE = with(func(ctx context.Context, out io.Writer, database *db.DB, svc *classify.Service, ai *aiconfig.Config) error {
		ownerID, err := database.TaxonomyOwner(ctx, *ownerFlag)
		if err != nil {
			return err
		}
		r, err := svc.Consolidate(ctx, ownerID)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "%d label(s): %d attached to a category, %d new pending categor(ies), %d unchanged\n", r.Labels, r.Attached, r.NewCategories, r.Unchanged)
		return nil
	})
	byID := func(use, short string, args cobra.PositionalArgs, f func(ctx context.Context, d *db.DB, ownerID int, args []string) error) *cobra.Command {
		c := &cobra.Command{Use: use, Short: short, Args: args}
		c.RunE = func(cmd *cobra.Command, a []string) error {
			ctx := cmd.Context()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			ownerID, err := database.TaxonomyOwner(ctx, *ownerFlag)
			if err != nil {
				return err
			}
			return f(ctx, database, ownerID, a)
		}
		return c
	}
	atoi := func(s string) (int, error) {
		n, err := strconv.Atoi(s)
		if err != nil {
			return 0, fmt.Errorf("%q is not a category id (see \"taxonomy list\")", s)
		}
		return n, nil
	}
	validate := byID("validate ID", "Validate a category: its name joins the vocabulary offered to the model", cobra.ExactArgs(1), func(ctx context.Context, d *db.DB, ownerID int, a []string) error {
		id, err := atoi(a[0])
		if err != nil {
			return err
		}
		return d.SetCategoryStatus(ctx, ownerID, id, db.CategoryValidated)
	})
	reject := byID("reject ID", "Reject a proposed category: its labels stay as they are and are not proposed again", cobra.ExactArgs(1), func(ctx context.Context, d *db.DB, ownerID int, a []string) error {
		id, err := atoi(a[0])
		if err != nil {
			return err
		}
		return d.SetCategoryStatus(ctx, ownerID, id, db.CategoryRejected)
	})
	rename := byID("rename ID NAME", "Change the canonical name of a category", cobra.ExactArgs(2), func(ctx context.Context, d *db.DB, ownerID int, a []string) error {
		id, err := atoi(a[0])
		if err != nil {
			return err
		}
		return d.RenameCategory(ctx, ownerID, id, a[1])
	})
	merge := byID("merge FROM INTO", "Merge category FROM into INTO", cobra.ExactArgs(2), func(ctx context.Context, d *db.DB, ownerID int, a []string) error {
		from, err := atoi(a[0])
		if err != nil {
			return err
		}
		into, err := atoi(a[1])
		if err != nil {
			return err
		}
		return d.MergeCategories(ctx, ownerID, from, into)
	})
	tax.AddCommand(list, cons, validate, reject, rename, merge)
	return tax
}

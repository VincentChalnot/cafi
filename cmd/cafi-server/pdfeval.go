package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/pdfeval"
	"github.com/VincentChalnot/cafi/internal/processors"
	"github.com/spf13/cobra"
)

func pdfEvalCmd() *cobra.Command {
	var source, owner, only string
	var roots []string
	var sample, excerpt int
	var seed int64
	var asJSON, blind, noWait bool
	cmd := &cobra.Command{
		Use:   "pdfeval",
		Short: "I8: does the classifier's decision change with the way a PDF is turned into text? Aggregates only",
		Long: `Draw a seeded random sample of PDF blobs from the local sources, extract each with
every method of [pdf_eval] (by default pdftotext on two pages, pdf2md, Docling),
classify each PDF with each extract using the file classifier, and print only
aggregates: the pairwise agreement of the decisions (kind and theme), the extraction
time per method (mean and 95th percentile) and the failures. No path, name or text
is ever printed. A method whose tool or service is absent is reported as skipped.

The PDFs of sources with a path (strategy local) are read in place; the files of
any other source can be read from a directory with --root CODE=DIR, each one only if
its BLAKE3 matches the indexed content.

Needs [llm] in CAFI_AI_FILE, and the folders of the source computed.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			database, pool, cfg, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			if source != "" {
				// Name the ambiguity here, not as an empty sample.
				if _, err := sourceID(ctx, database, source, owner); err != nil {
					return err
				}
			}
			svc, ai, err := newClassifier(ctx, cfg, database, "")
			if err != nil {
				return err
			}
			pe := ai.PDFEval
			if cmd.Flags().Changed("sample") {
				pe.Sample = sample
			}
			if !cmd.Flags().Changed("excerpt-chars") {
				excerpt = pe.ExcerptChars
			}
			if excerpt == 0 {
				excerpt = ai.Classify.Summary.ExcerptChars
			}
			if pe.Methods, err = selectMethods(pe.Methods, only); err != nil {
				return err
			}
			pc, err := processors.Parse(nil, "pdfeval")
			if err != nil {
				return err
			}
			work := filepath.Join(os.TempDir(), "cafi-pdfeval")
			if err := os.MkdirAll(work, 0o700); err != nil {
				return err
			}
			defer func() { _ = os.RemoveAll(work) }()
			exe, _ := os.Executable()
			runner := &processors.Runner{Config: pc, WorkDir: work, SandboxExe: exe}
			rootMap := map[string]string{}
			for _, r := range roots {
				code, dir, ok := strings.Cut(r, "=")
				if !ok || code == "" || dir == "" {
					return fmt.Errorf("invalid --root %q: want CODE=DIR", r)
				}
				rootMap[code] = dir
			}
			errOut := cmd.ErrOrStderr()
			rep, err := pdfeval.Run(ctx, pdfeval.Options{
				DB: database, Judge: svc, Methods: pdfeval.Methods(pe, runner, nil),
				Source: source, Owner: owner, Roots: rootMap, Seed: seed, Sample: pe.Sample, ExcerptChars: excerpt, MinTextChars: pe.MinTextChars,
				BlindNames: blind, Wait: !noWait, PromptVersion: svc.Prompts.Files.Version,
				Progress: func(s string) { _, _ = fmt.Fprintln(errOut, s) },
			})
			if err != nil {
				return err
			}
			if asJSON {
				return rep.PrintJSON(cmd.OutOrStdout())
			}
			rep.Print(cmd.OutOrStdout())
			return nil
		},
	}
	cmd.Flags().StringVar(&source, "source", "", "Only the PDFs of this source (default: every local source)")
	cmd.Flags().StringVar(&owner, "owner", "", "Username of the owner: needed when several users have a source with the --source code (without --source: only this user's PDFs)")
	cmd.Flags().IntVar(&sample, "sample", 30, "Number of PDFs (default: [pdf_eval] sample)")
	cmd.Flags().Int64Var(&seed, "seed", 1, "Seed of the sample: the same seed on the same data draws the same PDFs")
	cmd.Flags().IntVar(&excerpt, "excerpt-chars", 0, "Characters of each extract the classifier gets (default [pdf_eval] excerpt_chars, then [classify.summary] excerpt_chars)")
	cmd.Flags().StringArrayVar(&roots, "root", nil, "Directory of a source on this machine: CODE=DIR (repeatable), to read a remote source's files from a mounted copy; the BLAKE3 of every file is checked")
	cmd.Flags().StringVar(&only, "methods", "", "Comma-separated names of the configured methods to compare (default: all)")
	cmd.Flags().BoolVar(&blind, "blind-names", false, "Give the classifier \"document.pdf\" instead of the file name, so names cannot carry the topic")
	cmd.Flags().BoolVar(&noWait, "no-wait", false, "Fail when the model endpoint is unavailable instead of waiting for it")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Print the report as JSON")
	return cmd
}

// selectMethods keeps the configured methods named in the comma-separated list
// (all of them when the list is empty); at least two must remain to compare.
func selectMethods(all []aiconfig.EvalMethod, only string) ([]aiconfig.EvalMethod, error) {
	if strings.TrimSpace(only) == "" {
		return all, nil
	}
	keep := map[string]bool{}
	for _, n := range strings.Split(only, ",") {
		keep[strings.TrimSpace(n)] = true
	}
	var out []aiconfig.EvalMethod
	for _, m := range all {
		if keep[m.Name] {
			out = append(out, m)
			delete(keep, m.Name)
		}
	}
	if len(keep) > 0 || len(out) < 2 {
		return nil, fmt.Errorf("--methods must name at least two of the configured methods (unknown: %d)", len(keep))
	}
	return out, nil
}

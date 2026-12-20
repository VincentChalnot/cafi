// Command cafi-fixtures generates the deterministic fixture tree and its
// manifest of expected labels (see docs/fixtures.md).
package main

import (
	"fmt"
	"os"
	"time"

	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/spf13/cobra"
)

func main() {
	var out, manifest, profile string
	var seed uint64
	var broken, dryRun bool
	var scale float64
	cmd := &cobra.Command{
		Use:   "cafi-fixtures",
		Short: "Generate the Cafi test fixture tree and its manifest",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if out == "" {
				return fmt.Errorf("--out is required")
			}
			if manifest == "" {
				manifest = out + ".manifest.json"
			}
			if fixtures.Profile(profile) == fixtures.ProfileHuge {
				return generateHuge(out, manifest, seed, scale, dryRun)
			}
			m, err := fixtures.GenerateWith(out, fixtures.Options{Seed: seed, Profile: fixtures.Profile(profile), Broken: broken})
			if err != nil {
				return err
			}
			if err := m.Write(manifest); err != nil {
				return err
			}
			fmt.Printf("Generated %d files in %d directories under %s\nManifest: %s\n", len(m.Files), len(m.Dirs), out, manifest)
			return nil
		},
	}
	cmd.Flags().StringVar(&out, "out", "", "Directory to generate the tree into (must be empty or absent)")
	cmd.Flags().StringVar(&manifest, "manifest", "", "Manifest path (default: <out>.manifest.json, outside the tree)")
	cmd.Flags().StringVar(&profile, "profile", string(fixtures.ProfileSmall), "Corpus size: small (the historical tree), medium, large or huge (about a million tiny files, no labels: see docs/fixtures.md)")
	cmd.Flags().Float64Var(&scale, "scale", 1, "Huge profile only: multiplies every count (1 is about a million files)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Huge profile only: plan and count the tree without writing it")
	cmd.Flags().BoolVar(&broken, "broken", false, "Add the deliberately damaged files to a small corpus (medium and large always have them)")
	cmd.Flags().Uint64Var(&seed, "seed", 42, "Seed of the generator")
	if err := cmd.Execute(); err != nil {
		os.Exit(1)
	}
}

// generateHuge writes the huge corpus and its summary (there is no label manifest at this size).
func generateHuge(out, manifest string, seed uint64, scale float64, dryRun bool) error {
	start := time.Now()
	s, err := fixtures.GenerateHuge(out, fixtures.HugeOptions{Seed: seed, Scale: scale, DryRun: dryRun})
	if err != nil {
		return err
	}
	if !dryRun {
		if err := s.Write(manifest); err != nil {
			return err
		}
	}
	fmt.Printf("%d files (%d empty, %d bytes) in %d directories, %d distinct contents, %d duplicate clusters holding %d files, %d directories over 10,000 children, depth %d, in %s\n",
		s.Files, s.EmptyFiles, s.Bytes, s.Dirs, s.UniqueContents, s.DuplicateClusters, s.FilesInClusters, s.DirsOver10k, s.MaxDepth, time.Since(start).Round(time.Second))
	if !dryRun {
		fmt.Printf("Summary: %s\n", manifest)
	}
	return nil
}

// Command cafi-fixtures generates the deterministic fixture tree and its
// manifest of expected labels (see docs/fixtures.md).
package main

import (
	"fmt"
	"os"

	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/spf13/cobra"
)

func main() {
	var out, manifest, profile string
	var seed uint64
	var broken bool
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
	cmd.Flags().StringVar(&profile, "profile", string(fixtures.ProfileSmall), "Corpus size: small (the historical tree), medium or large")
	cmd.Flags().BoolVar(&broken, "broken", false, "Add the deliberately damaged files to a small corpus (medium and large always have them)")
	cmd.Flags().Uint64Var(&seed, "seed", 42, "Seed of the generator")
	if err := cmd.Execute(); err != nil {
		os.Exit(1)
	}
}

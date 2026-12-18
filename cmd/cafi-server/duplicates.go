package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/spf13/cobra"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/duplicates"
)

// duplicatesCmd groups pHash computation and duplicate clustering
// (docs/specs/08-duplicates.md).
func duplicatesCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "duplicates",
		Short: "Perceptual hashes and duplicate clusters (exact, near, visual)",
	}
	cmd.AddCommand(phashCmd(), buildDuplicatesCmd(), duplicatesReportCmd())
	return cmd
}

func phashCmd() *cobra.Command {
	var roots []string
	var immichURL, keyEnv string
	var workers, limit int
	var retry bool
	cmd := &cobra.Command{
		Use:   "phash",
		Short: "Compute the pHash of the image blobs that have none",
		Long: `Hashes the images of the index. The bytes come from, in order:
  1. the files the server can read, verified against the blob's BLAKE3
     (--root CODE=DIR, or the path of a source of strategy "local");
  2. with --immich-url, Immich's preview of the matched asset (GET
     /api/assets/{id}/thumbnail?size=preview; the key, in the variable named by
     --api-key-env, only needs the asset.view permission). Originals are never fetched from Immich.
Images nobody can serve are left for a later run; undecodable ones are remembered.
Output is aggregate counts only.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			_, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			local := &duplicates.LocalFiles{Pool: pool, Roots: map[string]string{}}
			for _, r := range roots {
				code, dir, ok := strings.Cut(r, "=")
				if !ok || code == "" || dir == "" {
					return fmt.Errorf("invalid --root %q: want CODE=DIR", r)
				}
				local.Roots[code] = dir
			}
			chain := duplicates.Chain{local}
			if immichURL != "" {
				key := os.Getenv(keyEnv)
				if key == "" {
					return fmt.Errorf("$%s is empty: the Immich API key is required with --immich-url", keyEnv)
				}
				chain = append(chain, &duplicates.ImmichPreviews{Pool: pool, BaseURL: immichURL, APIKey: key})
			}
			rep, err := duplicates.ComputePHashes(ctx, pool, chain, duplicates.PHashOptions{Workers: workers, Limit: limit, Retry: retry, Progress: progress})
			if rep != nil {
				fmt.Printf("\n=== pHash ===\nImages seen:  %d\nHashed:       %d (flat, unusable for grouping: %d)\n", rep.Candidates, rep.Hashed, rep.Flat)
				for _, k := range sortedKeys(rep.ByOrigin) {
					fmt.Printf("  from %-16s %d\n", k, rep.ByOrigin[k])
				}
				fmt.Printf("No content available: %d\nChanged since the scan: %d\nTransient errors: %d\n", rep.Unavailable, rep.Changed, rep.Transient)
				for _, k := range sortedKeys(rep.Failed) {
					fmt.Printf("Failed, %s: %d\n", k, rep.Failed[k])
				}
				fmt.Printf("Duration: %.1fs\n", rep.Seconds)
			}
			return err
		},
	}
	cmd.Flags().StringArrayVar(&roots, "root", nil, "Directory of a source on this machine: CODE=DIR (repeatable)")
	cmd.Flags().StringVar(&immichURL, "immich-url", "", "Immich base URL: fetch the previews of Immich assets for images with no readable original")
	cmd.Flags().StringVar(&keyEnv, "api-key-env", "IMMICH_API_KEY", "Environment variable holding the Immich API key")
	cmd.Flags().IntVar(&workers, "workers", 4, "Images processed concurrently")
	cmd.Flags().IntVar(&limit, "limit", 0, "Stop after this many images (0: all)")
	cmd.Flags().BoolVar(&retry, "retry", false, "Also retry the images that failed to decode before")
	return cmd
}

func buildDuplicatesCmd() *cobra.Command {
	var threshold int
	cmd := &cobra.Command{
		Use:   "build",
		Short: "Compute the exact, near and visual duplicate clusters (replaces the previous build)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			_, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			rep, err := duplicates.BuildClusters(ctx, pool, duplicates.BuildOptions{NearThreshold: threshold, Progress: progress})
			if err != nil {
				return err
			}
			fmt.Printf("\n=== Duplicate clusters (build %d, near threshold %d bits) ===\n", rep.BuildID, rep.NearThreshold)
			fmt.Printf("Images compared: %d (flat, left out: %d)\n", rep.HashedImages, rep.FlatImages)
			for _, k := range []struct {
				name string
				s    duplicates.KindStats
			}{{"exact", rep.Exact}, {"near", rep.Near}, {"visual", rep.Visual}} {
				fmt.Printf("%-7s %7d clusters, %8d members, %s reclaimable\n", k.name, k.s.Clusters, k.s.Members, humanBytes(k.s.ReclaimableBytes))
			}
			if len(rep.NearByDistance) > 0 {
				var ds []int
				for d := range rep.NearByDistance {
					ds = append(ds, d)
				}
				sort.Ints(ds)
				fmt.Print("Near clusters by largest pairwise distance:")
				for _, d := range ds {
					fmt.Printf(" %d bits: %d;", d, rep.NearByDistance[d])
				}
				fmt.Printf("\nChained beyond the threshold: %d\n", rep.ChainedNear)
			}
			fmt.Printf("Duration: %.1fs\n", rep.Seconds)
			return nil
		},
	}
	cmd.Flags().IntVar(&threshold, "near-threshold", duplicates.DefaultNearThreshold, "Largest pHash distance, in bits, at which images are grouped (1-15)")
	return cmd
}

func duplicatesReportCmd() *cobra.Command {
	var f importFlags
	cmd := &cobra.Command{
		Use:   "report",
		Short: "Print the summary of the last build for a user's source",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			_, _, closeFn, h, err := f.resolve(ctx)
			if err != nil {
				return err
			}
			defer closeFn()
			var uid int
			if err := h.pool.QueryRow(ctx, `SELECT id FROM users WHERE username = $1`, f.user).Scan(&uid); err != nil {
				return err
			}
			sc, err := db.New(h.pool).LoadScope(ctx, uid, nil, false)
			if err != nil {
				return err
			}
			sum, err := (&duplicates.Store{Pool: h.pool}).Summary(ctx, sc, f.source)
			if err != nil {
				return err
			}
			fmt.Printf("Last build: %s\n", sum.BuiltAt)
			for _, k := range []string{"exact", "near", "visual"} {
				ks := sum.Kinds[k]
				fmt.Printf("%-7s %7d clusters, %8d members, %s reclaimable\n", k, ks.Clusters, ks.Members, humanBytes(ks.ReclaimableBytes))
			}
			return nil
		},
	}
	f.bind(cmd)
	_ = cmd.Flags().MarkHidden("map-prefix")
	return cmd
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

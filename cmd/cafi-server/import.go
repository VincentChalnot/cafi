package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spf13/cobra"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/importer"
	"github.com/VincentChalnot/cafi/internal/importer/immich"
	"github.com/VincentChalnot/cafi/internal/importer/sist2"
)

// importCmd groups the importers of data produced by other tools
// (docs/specs/07-importers.md).
func importCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "import",
		Short: "Import data from other tools (sist2, Immich) onto the indexed files of a source",
		Long: `Imports attach text, OCR, hashes, EXIF, CLIP embeddings and duplicate groups
produced by other tools to the blobs Cafi indexed, when the external record has
the same source-relative path, size and mtime as an indexed file. A file that
changed since inherits nothing. An import replaces the previous import of the
same kind, source and label, in one transaction.

Run it after the source was scanned: files not scanned yet are reported as
orphans, and a later run picks them up. Output is aggregate counts only.`,
	}
	cmd.AddCommand(importSist2Cmd(), importImmichCmd(), importReportCmd())
	return cmd
}

type importFlags struct {
	user, source, label string
	maps                []string
}

func (f *importFlags) bind(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.user, "user", "", "Cafi user owning the source")
	cmd.Flags().StringVar(&f.source, "source", "", "Cafi source code the files belong to")
	cmd.Flags().StringVar(&f.label, "label", "", "Distinguishes several imports of the same kind into one source")
	cmd.Flags().StringArrayVar(&f.maps, "map-prefix", nil,
		"Rewrite an external path prefix into a source-relative one: FROM=TO (repeatable, longest FROM wins; TO may be empty). "+
			"Without any mapping, external paths are taken as relative to the source root; with mappings, paths outside every FROM are not imported")
	_ = cmd.MarkFlagRequired("user")
	_ = cmd.MarkFlagRequired("source")
}

// poolHandle carries what an import command needs from initDB.
type poolHandle struct {
	database *db.DB
	pool     *pgxpool.Pool
}

func (f *importFlags) resolve(ctx context.Context) (sourceID int, maps []importer.PrefixMap, closeFn func(), pool *poolHandle, err error) {
	maps, err = importer.ParseMaps(f.maps)
	if err != nil {
		return 0, nil, nil, nil, err
	}
	database, p, _, err := initDB(ctx)
	if err != nil {
		return 0, nil, nil, nil, err
	}
	userID, err := database.GetUserID(ctx, f.user)
	if err != nil {
		p.Close()
		return 0, nil, nil, nil, fmt.Errorf("invalid user %q: %w", f.user, err)
	}
	sourceID, err = database.GetSourceID(ctx, userID, f.source)
	if err != nil {
		p.Close()
		return 0, nil, nil, nil, fmt.Errorf("invalid source %q: %w", f.source, err)
	}
	return sourceID, maps, p.Close, &poolHandle{database: database, pool: p}, nil
}

func progress(line string) { fmt.Fprintln(os.Stderr, line) }

func importSist2Cmd() *cobra.Command {
	var f importFlags
	cmd := &cobra.Command{
		Use:   "sist2 <index file>",
		Short: "Import a sist2 SQLite index (sqlite-index search index, or scan index)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			src, err := sist2.Open(args[0])
			if err != nil {
				return err
			}
			defer src.Close()
			sourceID, maps, closeFn, h, err := f.resolve(ctx)
			if err != nil {
				return err
			}
			defer closeFn()
			rep, err := importer.Run(ctx, h.pool, src, importer.Options{SourceID: sourceID, Label: f.label, Maps: maps, Progress: progress})
			if err != nil {
				return err
			}
			printReport(rep)
			return nil
		},
	}
	f.bind(cmd)
	return cmd
}

func importImmichCmd() *cobra.Command {
	var f importFlags
	var apiURL, apiKeyEnv, clipModel string
	var allowOther bool
	cmd := &cobra.Command{
		Use:   "immich",
		Short: "Import from an Immich database (read-only) and, optionally, its API",
		Long: `Reads the Immich Postgres database named by $IMMICH_DB_DSN (use a read-only role;
the connection is opened read-only regardless). The importer targets Immich ` + immich.TargetVersion + ` and
refuses any other schema. --api-url (with the key in the variable named by
--api-key-env) only reads the server version. CLIP embeddings go to their own table.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			dsn := os.Getenv("IMMICH_DB_DSN")
			if dsn == "" {
				return fmt.Errorf("IMMICH_DB_DSN is not set")
			}
			src, err := immich.Open(ctx, dsn, immich.Options{
				AllowOtherSchema: allowOther, ClipModel: clipModel, APIURL: apiURL, APIKey: os.Getenv(apiKeyEnv),
			})
			if err != nil {
				return err
			}
			defer src.Close()
			sourceID, maps, closeFn, h, err := f.resolve(ctx)
			if err != nil {
				return err
			}
			defer closeFn()
			rep, err := importer.Run(ctx, h.pool, src, importer.Options{SourceID: sourceID, Label: f.label, Maps: maps, Progress: progress})
			if err != nil {
				return err
			}
			printReport(rep)
			return nil
		},
	}
	f.bind(cmd)
	cmd.Flags().StringVar(&apiURL, "api-url", "", "Immich base URL; only used to read the server version")
	cmd.Flags().StringVar(&apiKeyEnv, "api-key-env", "IMMICH_API_KEY", "Environment variable holding the Immich API key")
	cmd.Flags().StringVar(&clipModel, "clip-model", "", "CLIP model recorded with the embeddings (default: Immich's configured model)")
	cmd.Flags().BoolVar(&allowOther, "allow-other-schema", false, "Accept an Immich schema at another migration level if all required columns exist")
	return cmd
}

func importReportCmd() *cobra.Command {
	var f importFlags
	cmd := &cobra.Command{
		Use:   "report",
		Short: "Print the report of the last import of each kind for a source",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			sourceID, _, closeFn, h, err := f.resolve(ctx)
			if err != nil {
				return err
			}
			defer closeFn()
			rows, err := h.pool.Query(ctx,
				`SELECT report FROM imports WHERE source_id=$1 AND ($2 = '' OR label=$2) ORDER BY kind, label, id`, sourceID, f.label)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var raw []byte
				if err := rows.Scan(&raw); err != nil {
					return err
				}
				var rep importer.Report
				if err := json.Unmarshal(raw, &rep); err != nil {
					return err
				}
				printReport(&rep)
			}
			return rows.Err()
		},
	}
	f.bind(cmd)
	return cmd
}

func printReport(r *importer.Report) {
	fmt.Printf("\n=== Import report: %s (%s) ===\n", r.Kind, r.ToolVersion)
	fmt.Printf("Records read:        %d\n", r.Read)
	fmt.Printf("Outside the mapping: %d (not imported)\n", r.OutsideMap)
	for _, k := range sortedKeys(r.Skipped) {
		fmt.Printf("Skipped, %-11s %d\n", k+":", r.Skipped[k])
	}
	fmt.Printf("Imported records:    %d\n", r.Imported)
	pct := func(n int64) float64 {
		if r.Imported == 0 {
			return 0
		}
		return 100 * float64(n) / float64(r.Imported)
	}
	fmt.Printf("  matched:           %d (%.1f%%)\n", r.Matched, pct(r.Matched))
	fmt.Printf("  stale:             %d (%.1f%%)\n", r.Stale, pct(r.Stale))
	fmt.Printf("  orphan:            %d (%.1f%%)\n", r.Orphan, pct(r.Orphan))
	for _, k := range sortedKeys(r.Reasons) {
		fmt.Printf("    %-34s %d\n", k, r.Reasons[k])
	}
	fmt.Printf("Attached to matched files: text %d, ocr %d (%d chars), metadata %d, embeddings %d, duplicate groups %d\n",
		r.Texts["text"], r.Texts["ocr"], r.TextChars, r.Metadata, r.Embeddings, r.DupGroups)
	fmt.Println("By first-level folder (matched / stale / orphan):")
	for _, t := range r.ByTopLevel {
		fmt.Printf("  %-24s %8d %8d %8d\n", t.Folder, t.Matched, t.Stale, t.Orphan)
	}
	fmt.Printf("Duration: %.1fs\n", r.Seconds)
}

func sortedKeys(m map[string]int64) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

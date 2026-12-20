package httpapi

import (
	"fmt"
	"github.com/VincentChalnot/cafi/internal/authn"
	"net/http"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"golang.org/x/sync/errgroup"
)

const exportMaxNodes = 3000

// GET /api/v1/folders/{id}/export?depth=&reasons=
//
// The structure under a folder as Markdown: names, statistics, the decision on
// each folder (kind, theme, confidence, who decided), the reasons and the flags
// a reviewer cares about. Never file contents, and no file names. Meant to be
// read by a person or handed to another tool to think about a reorganisation.
func (s *Server) exportFolder(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "depth", "reasons")
	depth := q.integer("depth", 4, 1, 12)
	reasons := q.enum("reasons", "true", "true", "false") == "true"
	if q.err != nil {
		return q.err
	}
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	nodes, err := s.cfg.DB.DescendantsForExport(r.Context(), p.Access, f, depth, exportMaxNodes)
	if err != nil {
		return internalErr(err)
	}
	truncated := len(nodes) > exportMaxNodes
	if truncated {
		nodes = nodes[:exportMaxNodes]
	}
	var reasonsOf map[int64][]string
	if reasons {
		var ids []int64
		for _, n := range nodes {
			if n.Class != nil {
				ids = append(ids, n.Class.DecisionID)
			}
		}
		if reasonsOf, err = s.cfg.DB.DecisionReasons(r.Context(), p.Access, ids); err != nil {
			return internalErr(err)
		}
	}
	md := renderExport(f, nodes, depth, truncated, reasonsOf, s.now())
	name := "cafi-" + strings.ReplaceAll(f.SourceCode+"-"+strings.ReplaceAll(f.Path, "/", "_"), " ", "_") + ".md"
	w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="`+sanitizeFilename(name)+`"`)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(md))
	return nil
}

func sanitizeFilename(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == '"' || r == '\\' || r == '/' || r > 0x7e {
			return '_'
		}
		return r
	}, s)
}

func renderExport(root *db.Folder, nodes []db.Folder, depth int, truncated bool, reasons map[int64][]string, now time.Time) string {
	var b strings.Builder
	title := root.SourceCode
	if root.Path != "" {
		title += ":" + root.Path
	}
	fmt.Fprintf(&b, "# Structure of %s\n\n", title)
	fmt.Fprintf(&b, "Exported %s by Cafi. Folders only (%d levels below the starting folder): names, statistics, classification decisions and their reasons. No file names, no content.\n\n", now.UTC().Format("2006-01-02 15:04 UTC"), depth)
	var decided, review int
	for _, n := range nodes {
		if n.Class != nil {
			decided++
			if n.Class.NeedsReview {
				review++
			}
		}
	}
	fmt.Fprintf(&b, "%d folders listed, %d classified, %d to review.\n\n", len(nodes), decided, review)
	if truncated {
		fmt.Fprintf(&b, "> The list was cut at %d folders; export a sub-folder for the rest.\n\n", exportMaxNodes)
	}
	b.WriteString("Legend: `project` one unit of work · `thematic_block` one theme · `mixed` several themes · (confidence, who decided: marker, llm or human).\n\n")
	for _, n := range nodes {
		indent := strings.Repeat("  ", n.Depth-root.Depth)
		name := n.Name
		if n.Path == "" {
			name = n.SourceCode
		}
		fmt.Fprintf(&b, "%s- **%s/** — %s, %s", indent, mdEscape(name), plural(n.FileCount, "file"), humanSize(n.TotalSize))
		if n.MinMtime != nil && n.MaxMtime != nil {
			fmt.Fprintf(&b, ", %s → %s", time.Unix(*n.MinMtime, 0).UTC().Format("2006-01"), time.Unix(*n.MaxMtime, 0).UTC().Format("2006-01"))
		}
		if c := n.Class; c != nil {
			fmt.Fprintf(&b, " · `%s`", c.Kind)
			if c.Theme != "" {
				fmt.Fprintf(&b, " “%s”", mdEscape(c.Theme))
			}
			fmt.Fprintf(&b, " (%.2f, %s)", c.Confidence, c.Source)
			if c.NeedsReview && c.Source != db.SrcHuman {
				b.WriteString(" ⚠ to review")
			} else if c.NeedsReview {
				b.WriteString(" ⚠ content changed since you decided")
			}
			if c.Disagreement != nil && c.Source != db.SrcHuman {
				fmt.Fprintf(&b, " ⚠ %s", strings.ReplaceAll(*c.Disagreement, "_", " "))
			}
		} else if n.Project == nil || n.Project.Role == "root" {
			b.WriteString(" · not classified")
		}
		if p := n.Project; p != nil && p.Role == "root" && p.Type != nil {
			fmt.Fprintf(&b, " · project %s", *p.Type)
		} else if p != nil && p.Role == "inside" {
			b.WriteString(" · inside a project")
		}
		b.WriteString("\n")
		if n.Class != nil {
			for _, why := range reasons[n.Class.DecisionID] {
				fmt.Fprintf(&b, "%s  - %s\n", indent, mdEscape(why))
			}
		}
	}
	return b.String()
}

func mdEscape(s string) string {
	s = strings.NewReplacer("\n", " ", "\r", " ", "*", `\*`, "_", `\_`, "`", "'", "[", `\[`, "]", `\]`, "<", "&lt;").Replace(s)
	return strings.TrimSpace(s)
}

func plural(n int64, word string) string {
	if n == 1 {
		return "1 " + word
	}
	return fmt.Sprintf("%d %ss", n, word)
}

func humanSize(n int64) string {
	const k = 1024
	if n < k {
		return fmt.Sprintf("%d B", n)
	}
	v, unit := float64(n), "KB"
	for _, u := range []string{"KB", "MB", "GB", "TB"} {
		v /= k
		unit = u
		if v < k {
			break
		}
	}
	return fmt.Sprintf("%.1f %s", v, unit)
}

// GET /api/v1/dashboard?source=
func (s *Server) dashboard(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "source")
	if q.err != nil {
		return q.err
	}
	source := q.str("source")
	ctx := r.Context()
	if source != "" {
		if _, err := s.cfg.DB.GetSourceFolderState(ctx, p.Access, source); err != nil {
			return errf(http.StatusNotFound, CodeSourceNotFound, "no such source").with("source", source)
		}
	}
	// The aggregates are independent and the slow ones (seconds on a million files) are all there is to wait for:
	// they run side by side, so the dashboard takes as long as the slowest instead of the sum (D298).
	var (
		st       *db.IndexStats
		cp       *db.ClassificationProgress
		folders  int64
		es       db.EmbedStats
		model    *db.EmbedModel
		rescanR  *db.RescanEntry
		eg, gctx = errgroup.WithContext(ctx)
	)
	eg.Go(func() (err error) { st, err = s.cfg.DB.GetIndexStats(gctx, p.Access); return })
	eg.Go(func() (err error) { cp, err = s.cfg.DB.ClassificationProgress(gctx, p.Access, source); return })
	eg.Go(func() (err error) { folders, err = s.cfg.DB.CountFolders(gctx, p.Access, source); return })
	eg.Go(func() error {
		if m, err := s.cfg.DB.ActiveModel(gctx); err != nil || m == nil {
			return nil // no model: embedding is off, as before
		} else if es, err = s.cfg.DB.EmbedStats(gctx, p.Access, m.ID); err != nil {
			return err
		} else {
			model = m
		}
		return nil
	})
	eg.Go(func() (err error) { rescanR, err = s.cfg.DB.LastRescan(gctx, p.Access, source); return })
	if err := eg.Wait(); err != nil {
		return internalErr(err)
	}
	embedding := map[string]any{"enabled": false}
	if model != nil {
		embedding = map[string]any{"enabled": true, "model": model.Code, "vectors": es.Vectors, "queue": es.Queue,
			"last_progress_at": rfc3339Ptr2(es.Activity.LastProgressAt), "oldest_pending_at": rfc3339Ptr2(es.Activity.OldestPendingAt)}
		service := map[string]any{"state": "unknown"}
		if ss, err := s.cfg.DB.GetEmbeddingServiceState(ctx); err != nil {
			return internalErr(err)
		} else if ss != nil {
			service = map[string]any{"state": ss.State, "since": ss.Since.UTC().Format(time.RFC3339), "seen_at": ss.UpdatedAt.UTC().Format(time.RFC3339),
				"last_ok_at": rfc3339Ptr2(ss.LastOKAt), "last_error": ss.LastError, "endpoint": ss.Endpoint}
		}
		embedding["service"] = service
	}
	llmState := map[string]any{"configured": s.cfg.LLMConfigured, "state": "unknown"}
	if ls, err := s.cfg.DB.GetLLMState(ctx, p.UserID); err != nil {
		return internalErr(err)
	} else if ls != nil {
		llmState["state"] = ls.State
		llmState["since"] = ls.Since.UTC().Format(time.RFC3339)
		llmState["seen_at"] = ls.UpdatedAt.UTC().Format(time.RFC3339)
		llmState["last_ok_at"] = rfc3339Ptr2(ls.LastOKAt)
		llmState["last_error"] = ls.LastError
		llmState["model"] = ls.Model
		llmState["endpoint"] = ls.Endpoint
	}
	sourcesOf := func(list []db.AwaitingSource) []map[string]any {
		out := make([]map[string]any, 0, len(list))
		for _, as := range list {
			out = append(out, map[string]any{"source": as.Code, "blobs": as.Blobs, "since": as.Since.UTC().Format(time.RFC3339), "online": s.sourceOnline(as.ID)})
		}
		return out
	}
	awaiting, waiting := sourcesOf(st.AwaitingSources), sourcesOf(st.WaitingForClient)
	eligible := cp.Eligible
	var rescan any
	if lr := rescanR; lr != nil {
		rescan = map[string]any{"at": lr.At.UTC().Format(time.RFC3339), "changed": lr.Changed, "requeued": lr.Requeued, "flagged": lr.Flagged, "baselined": lr.Baseline}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"source": source,
		"inventory": map[string]any{
			"paths": st.Paths, "blobs": st.Blobs, "total_bytes": st.TotalBytes, "folders": folders, "folders_stale_sources": st.FoldersStaleCount,
		},
		"extraction": map[string]any{"blobs_with_content": st.BlobsWithContent, "blobs": st.Blobs, "queue": st.QueueByStatus,
			"last_progress_at": rfc3339Ptr2(st.Extraction.LastProgressAt), "oldest_pending_at": rfc3339Ptr2(st.Extraction.OldestPendingAt), "awaiting_sources": awaiting, "waiting_for_client": waiting},
		"embedding": embedding,
		"classification": map[string]any{
			"eligible": eligible, "decided": cp.Decided, "unclassified": eligible - cp.Decided,
			"by_kind": cp.ByKind, "by_source": cp.BySource, "needs_review": cp.NeedsReview, "candidates": cp.Candidates,
			"disagreements": cp.Disagreement, "file_decisions": cp.Files, "prompts": cp.Prompts, "queue": cp.Queue,
			"last_progress_at": rfc3339Ptr2(cp.Activity.LastProgressAt), "oldest_pending_at": rfc3339Ptr2(cp.Activity.OldestPendingAt),
		},
		"llm":    llmState,
		"rescan": rescan,
	})
	return nil
}

func rfc3339Ptr2(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := t.UTC().Format(time.RFC3339)
	return &s
}

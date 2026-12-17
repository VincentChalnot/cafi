package tidy

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// RenderJSON is the machine-readable form of a revision: the stored operations, the hash, who approved.
// It is a pure function of the revision, so asking twice gives the same bytes.
func RenderJSON(r *Revision) []byte {
	c := *r
	c.ApprovedAt = c.ApprovedAt.UTC()
	b, _ := json.MarshalIndent(c, "", "  ")
	return append(b, '\n')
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

func ref(source, path string) string {
	if path == "" {
		return "`" + source + ":/`"
	}
	return "`" + source + ":" + path + "`"
}

var kindLabel = map[string]string{
	KindMoveFolder:     "Move folder",
	KindMoveFile:       "Move file",
	KindMergeFolders:   "Merge folder into",
	KindArchiveProject: "Archive project",
	KindDeleteCopy:     "Quarantine the duplicate",
	KindCopyPaperless:  "Send to Paperless",
}

// RenderMarkdown is the dry-run a person reads before anything is executed: what the revision covers,
// how much it moves, and every step in the order an executor would apply it, with the rule that
// proposed it. A pure function of the stored revision.
func RenderMarkdown(r *Revision) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "# Tidy plan \"%s\", revision %d\n\n", r.PlanName, r.Rev)
	fmt.Fprintf(&b, "- Approved by **%s** on %s\n", r.ApprovedBy, r.ApprovedAt.UTC().Format("2006-01-02 15:04:05 UTC"))
	fmt.Fprintf(&b, "- Scope: %s, %s side, path `%s`\n", strings.Join(r.Scope.Sources, ", "), r.Scope.Side, orRoot(r.Scope.Path))
	fmt.Fprintf(&b, "- Layout `%s`, taxonomy `%s`\n", r.Layout, r.Scope.Taxonomy)
	fmt.Fprintf(&b, "- SHA-256 `%s`\n", r.SHA256)
	if r.Signature != nil {
		fmt.Fprintf(&b, "- Signature `%s`\n", *r.Signature)
	} else {
		b.WriteString("- Unsigned (signing arrives with the executor)\n")
	}
	if r.Note != "" {
		fmt.Fprintf(&b, "- Note: %s\n", r.Note)
	}
	if r.ReviewOnly {
		b.WriteString("- **Review only**: approved before revisions carried their verification basis; it cannot be exported for execution.\n")
	}
	if r.Partial {
		b.WriteString("- **Partial view**: you see only the operations on folders you may browse; the hash covers them all.\n")
	}
	var moved, quarantined int64
	byKind := map[string]int{}
	for _, o := range r.Ops {
		byKind[o.Kind]++
		if o.Kind == KindDeleteCopy {
			quarantined += o.Bytes
		} else {
			moved += o.Bytes
		}
	}
	b.WriteString("\n## Summary\n\n")
	b.WriteString("This plan changes nothing by itself: it lists what an executor would do once it exists, and nothing is ever deleted (copies go to quarantine).\n\n")
	if len(r.Ops) == 0 {
		b.WriteString("No operation.\n")
	}
	for _, k := range sortedKeys(byKind) {
		fmt.Fprintf(&b, "- %s: %d\n", kindLabel[k], byKind[k])
	}
	if len(r.Ops) > 0 {
		fmt.Fprintf(&b, "- Moved: %s; quarantined: %s\n", humanBytes(moved), humanBytes(quarantined))
	}
	b.WriteString("\n## Steps\n\n")
	ops := append([]RevOp(nil), r.Ops...)
	sort.SliceStable(ops, func(i, j int) bool { return ops[i].Seq < ops[j].Seq })
	idx := map[int64]int{}
	for i, o := range ops {
		idx[o.ID] = i + 1
	}
	for i, o := range ops {
		switch o.Kind {
		case KindDeleteCopy:
			fmt.Fprintf(&b, "%d. %s %s (%s); kept: %s\n", i+1, kindLabel[o.Kind], ref(o.Source, o.SrcPath), humanBytes(o.Bytes), keptRef(o))
		default:
			fmt.Fprintf(&b, "%d. %s %s → %s (%d files, %s)\n", i+1, kindLabel[o.Kind], ref(o.Source, o.SrcPath), ref(orSrc(o.DstSource, o.Source), o.DstPath), o.Files, humanBytes(o.Bytes))
		}
		if rule, ok := o.Rationale["rule"].(string); ok {
			conf, _ := o.Rationale["confidence"].(float64)
			who := "model"
			if h, _ := o.Rationale["human"].(bool); h {
				who = "human decision"
			}
			fmt.Fprintf(&b, "   - rule `%s`, %s, confidence %.2f\n", rule, who, conf)
		}
		if o.ProposedDst != "" {
			fmt.Fprintf(&b, "   - the rules proposed `%s`; edited by a person\n", o.ProposedDst)
		}
		var deps []string
		for _, d := range o.DependsOn {
			if n, ok := idx[d]; ok {
				deps = append(deps, fmt.Sprint(n))
			}
		}
		if len(deps) > 0 {
			fmt.Fprintf(&b, "   - after step %s\n", strings.Join(deps, ", "))
		}
		for _, w := range o.Warnings {
			fmt.Fprintf(&b, "   - warning: %s\n", w.Code)
		}
		if o.Note != "" {
			fmt.Fprintf(&b, "   - note: %s\n", o.Note)
		}
	}
	return []byte(b.String())
}

func keptRef(o RevOp) string {
	if k, ok := o.Rationale["kept_path"].(string); ok {
		src := o.Source
		if s, ok := o.Rationale["kept_source"].(string); ok {
			src = s
		}
		return ref(src, k)
	}
	return "-"
}

func orRoot(p string) string {
	if p == "" {
		return "/"
	}
	return p
}

func orSrc(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

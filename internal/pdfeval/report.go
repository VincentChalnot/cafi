package pdfeval

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"text/tabwriter"
)

// PrintJSON writes the report as JSON.
func (r *Report) PrintJSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}

// Print writes the report for a human. It holds aggregates only.
func (r *Report) Print(w io.Writer) {
	pf := func(f string, a ...any) { _, _ = fmt.Fprintf(w, f, a...) }
	pf("PDF extraction evaluation (I8)\n")
	pf("sample: %d PDFs asked, %d drawn (seed %d) out of %d on local sources", r.Requested, r.Sampled, r.Seed, r.Population)
	if r.RemoteOnly > 0 {
		pf(" (+ %d only on remote sources, unreadable here)", r.RemoteOnly)
	}
	pf("\nreadable now: %d, unavailable (moved, changed, folders not computed): %d\n", r.Sampled-r.Unavailable, r.Unavailable)
	pf("the classifier gets %d characters of each extract; file names %s; files prompt %s\n\n", r.ExcerptChars, map[bool]string{true: "hidden", false: "given"}[r.BlindNames], r.PromptFiles)

	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "METHOD\tSTATUS\tOK\tFAILED\tEMPTY\tTIME MEAN\tTIME P95\tCHARS\tCLASSIFIED\tTO REVIEW\tUNUSABLE")
	for _, m := range r.Methods {
		if m.Status != "ok" {
			_, _ = fmt.Fprintf(tw, "%s\tskipped: %s\t\t\t\t\t\t\t\t\t\n", m.Name, m.SkipReason)
			continue
		}
		fails := fmt.Sprint(m.Failed)
		if len(m.FailedBy) > 0 {
			var parts []string
			for k, n := range m.FailedBy {
				parts = append(parts, fmt.Sprintf("%s %d", k, n))
			}
			sort.Strings(parts)
			fails += " (" + strings.Join(parts, ", ") + ")"
		}
		_, _ = fmt.Fprintf(tw, "%s\tok\t%d/%d\t%s\t%d\t%.2fs\t%.2fs\t%.0f\t%d\t%d\t%d\n",
			m.Name, m.Succeeded, m.Attempted, fails, m.Empty, m.Seconds.Mean, m.Seconds.P95, m.MeanChars, m.Classified, m.ToReview, m.Unusable)
	}
	_ = tw.Flush()

	if len(r.Pairs) == 0 {
		pf("\nno pair of methods to compare (fewer than two ran)\n")
		return
	}
	pf("\nagreement on the PDFs both methods extracted (kind = %s)\n", r.KindMeaning)
	tw = tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "PAIR\tPDFS\tKIND\tTHEME\tTHEME OVER")
	for _, p := range r.Pairs {
		_, _ = fmt.Fprintf(tw, "%s ~ %s\t%d\t%.0f %%\t%.0f %%\t%d\n", p.A, p.B, p.Kind.N, 100*p.Kind.Share, 100*p.Theme.Share, p.Theme.N)
	}
	_ = tw.Flush()
}

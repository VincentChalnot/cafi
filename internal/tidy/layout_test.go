package tidy

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestShippedLayoutIsTheEmbeddedDefault(t *testing.T) {
	shipped, err := os.ReadFile("../../config/tidy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if string(shipped) != string(defaultYAML) {
		t.Fatal("config/tidy.yaml differs from internal/tidy/default.yaml: copy one onto the other")
	}
}

func TestDefaultLayout(t *testing.T) {
	l := DefaultLayout()
	if l.MinConfidence != 0.7 || l.MaxPathLength != 240 || l.OnCollision != CollisionSuffix || l.ArchiveAfter.Days != 18*30 {
		t.Fatalf("defaults: %+v", l)
	}
	var ids []string
	for _, r := range l.Rules {
		ids = append(ids, r.ID)
	}
	if got := strings.Join(ids, ","); got != "admin-documents,documents,projects-code,projects-creative,archive" {
		t.Fatalf("rules: %s", got)
	}
}

func writeLayout(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "tidy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLayoutFileExtendsTheDefault(t *testing.T) {
	p := writeLayout(t, `
version: 1
min_confidence: 0.85
protected: ["home:Backups"]
disable: [projects-creative]
rules:
  - id: invoices
    match: { theme: factures }
    target: "Documents/Factures/{year}"
  - id: documents
    match: { kind: thematic_block }
    target: "Classés/{theme}"
`)
	l, err := LoadLayout(p)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, r := range l.Rules {
		ids = append(ids, r.ID)
	}
	// The person's new rules come first, a rule with a default's id replaces it in place, disabled ones are gone.
	if got := strings.Join(ids, ","); got != "invoices,admin-documents,documents,projects-code,archive" {
		t.Fatalf("rules: %s", got)
	}
	if l.Rules[2].Target != "Classés/{theme}" || l.MinConfidence != 0.85 || len(l.Protected) != 2 {
		t.Fatalf("layout: %+v", l)
	}
	if l.Fingerprint() == DefaultLayout().Fingerprint() {
		t.Fatal("a different layout must have a different fingerprint")
	}
	if again, _ := LoadLayout(p); again.Fingerprint() != l.Fingerprint() {
		t.Fatal("the fingerprint is not stable")
	}
}

func TestLayoutRejectsMistakes(t *testing.T) {
	for name, body := range map[string]string{
		"unknown key":         "version: 1\nmin_confidance: 0.5\n",
		"wrong version":       "version: 2\n",
		"bad variable":        "version: 1\nrules:\n  - { id: x, match: {}, target: \"A/{colour}\" }\n",
		"absolute target":     "version: 1\nrules:\n  - { id: x, match: {}, target: \"/A\" }\n",
		"dot dot":             "version: 1\nrules:\n  - { id: x, match: {}, target: \"A/../B\" }\n",
		"no id":               "version: 1\nrules:\n  - { match: {}, target: \"A\" }\n",
		"mixed is not a kind": "version: 1\nrules:\n  - { id: x, match: { kind: mixed }, target: \"A\" }\n",
		"bad duration":        "version: 1\narchive_after: soon\n",
		"bad collision":       "version: 1\non_collision: overwrite\n",
		"bad protected":       "version: 1\nprotected: [\"Photos\"]\n",
		"confidence":          "version: 1\nmin_confidence: 1.5\n",
	} {
		if _, err := LoadLayout(writeLayout(t, body)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestDurationBefore(t *testing.T) {
	d, err := parseDuration("18m")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)
	if got := d.Before(now); got.After(now.AddDate(-1, -5, 0)) || got.Before(now.AddDate(-1, -7, 0)) {
		t.Fatalf("18 months before: %v", got)
	}
}

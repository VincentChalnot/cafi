package triage

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

func (w *world) decide(req DecideRequest) *DecideResult {
	w.t.Helper()
	res, err := w.store.Decide(context.Background(), w.sc, w.vincent, req)
	if err != nil {
		w.t.Fatal(err)
	}
	return res
}

func (w *world) humanRows() int {
	var n int
	if err := w.d.Pool.QueryRow(context.Background(), `SELECT count(*) FROM decisions WHERE source = 'human'`).Scan(&n); err != nil {
		w.t.Fatal(err)
	}
	return n
}

func (w *world) current(path string) *db.Decision {
	w.t.Helper()
	d, err := w.d.CurrentDecision(context.Background(), w.home, db.NodeFolder, path)
	if err != nil {
		w.t.Fatal(err)
	}
	return d
}

func TestAcceptRecordsTheShownVerdictAsThePersons(t *testing.T) {
	w := household(t)
	f := w.folder("Downloads/Divers 2021")
	res := w.decide(DecideRequest{Actions: []Action{{FolderID: f.ID, Action: "accept", ExpectedDecisionID: f.Class.DecisionID}}})
	if len(res.Decisions) != 1 || res.Decisions[0].Kind != db.KindBlock || res.Decisions[0].Theme != "Vacances" || res.BatchID == 0 {
		t.Fatalf("%+v", res)
	}
	d := w.current("Downloads/Divers 2021")
	if d.Source != db.SrcHuman || d.Kind != db.KindBlock || d.Theme != "Vacances" || d.Confidence != 1 || d.DecidedBy == nil || *d.DecidedBy != w.vincent || d.BatchID == nil || *d.BatchID != res.BatchID {
		t.Fatalf("%+v", d)
	}
	if _, ok := byPath(w.queue(QueueFilter{}))["Downloads/Divers 2021"]; ok {
		t.Error("a decided card stays in the queue")
	}
	// Accepting the card again: the verdict it showed is no longer the one in force.
	if _, err := w.store.Decide(context.Background(), w.sc, w.vincent, DecideRequest{Actions: []Action{{FolderID: f.ID, Action: "accept", ExpectedDecisionID: f.Class.DecisionID}}}); !errors.Is(err, ErrStaleCard) {
		t.Errorf("%v", err)
	}
	// Accepting what is in force: a person decided it already.
	if _, err := w.store.Decide(context.Background(), w.sc, w.vincent, DecideRequest{Actions: []Action{{FolderID: f.ID, Action: "accept", ExpectedDecisionID: res.Decisions[0].DecisionID}}}); !errors.Is(err, ErrNothingToAccept) {
		t.Errorf("%v", err)
	}
	// An unclassified folder has nothing to accept.
	m := w.folder("Misc/petit")
	if _, err := w.store.Decide(context.Background(), w.sc, w.vincent, DecideRequest{Actions: []Action{{FolderID: m.ID, Action: "accept", ExpectedDecisionID: 1}}}); !errors.Is(err, ErrNothingToAccept) {
		t.Errorf("%v", err)
	}
}

func TestCorrectionsKeepWhatTheyDoNotChange(t *testing.T) {
	w := household(t)
	div, fac, petit := w.folder("Downloads/Divers 2021"), w.folder("Documents/Factures"), w.folder("Misc/petit")
	res := w.decide(DecideRequest{Actions: []Action{
		{FolderID: div.ID, Action: "correct", Theme: "Voyages", ExpectedDecisionID: div.Class.DecisionID, Note: "c'était la Crète"},
		{FolderID: fac.ID, Action: "correct", Kind: db.KindMixed},
		{FolderID: petit.ID, Action: "correct", Kind: db.KindBlock, Theme: "Notes"},
	}})
	if len(res.Decisions) != 3 {
		t.Fatalf("%+v", res)
	}
	if d := w.current("Downloads/Divers 2021"); d.Kind != db.KindBlock || d.Theme != "Voyages" || d.Note != "c'était la Crète" {
		t.Errorf("a theme alone keeps the kind: %+v", d)
	}
	if d := w.current("Documents/Factures"); d.Kind != db.KindMixed || d.Theme != "" {
		t.Errorf("mixed has no theme: %+v", d)
	}
	if d := w.current("Misc/petit"); d.Kind != db.KindBlock || d.Theme != "Notes" {
		t.Errorf("%+v", d)
	}
}

func TestABatchIsRefusedAsAWholeOrRecordedWhole(t *testing.T) {
	w := household(t)
	div, petit := w.folder("Downloads/Divers 2021"), w.folder("Misc/petit")
	ctx := context.Background()
	for name, req := range map[string]DecideRequest{
		"a theme missing":    {Actions: []Action{{FolderID: div.ID, Action: "accept", ExpectedDecisionID: div.Class.DecisionID}, {FolderID: petit.ID, Action: "correct", Kind: db.KindBlock}}},
		"a folder twice":     {Actions: []Action{{FolderID: div.ID, Action: "accept", ExpectedDecisionID: div.Class.DecisionID}, {FolderID: div.ID, Action: "correct", Theme: "x"}}},
		"an unknown action":  {Actions: []Action{{FolderID: div.ID, Action: "delete"}}},
		"an unknown kind":    {Actions: []Action{{FolderID: div.ID, Action: "correct", Kind: "unknown"}}},
		"accept with a kind": {Actions: []Action{{FolderID: div.ID, Action: "accept", ExpectedDecisionID: div.Class.DecisionID, Kind: db.KindProject}}},
		"nothing":            {},
		"no such folder":     {Actions: []Action{{FolderID: div.ID, Action: "accept", ExpectedDecisionID: div.Class.DecisionID}, {FolderID: 99999, Action: "accept"}}},
	} {
		if _, err := w.store.Decide(ctx, w.sc, w.vincent, req); err == nil {
			t.Errorf("%s: accepted", name)
		}
		if n := w.humanRows(); n != 0 {
			t.Fatalf("%s: left %d decision(s) behind", name, n)
		}
	}
}

func siblingsWorld(t *testing.T) *world {
	w := newWorld(t)
	for _, f := range []string{"Trip/IMG 2021-03", "Trip/IMG 2021-04", "Trip/Nouveau dossier", "Trip/Nouveau dossier (2)", "Trip/Corse", "Trip/Taxes", "Trip/Decided", "Trip/proj"} {
		w.file(f, "a.jpg", 1000, "image/jpeg")
		w.file(f, "b.jpg", 1000, "image/jpeg")
	}
	w.file("Trip/proj", "go.mod", 10, "text/plain")
	w.file("Elsewhere/IMG 2021-05", "a.jpg", 1000, "image/jpeg")
	w.rebuild()
	w.llm("Trip/IMG 2021-03", db.KindBlock, "Vacances", 0.6)
	w.llm("Trip/IMG 2021-04", db.KindBlock, "Divers", 0.5)
	w.llm("Trip/Nouveau dossier", db.KindMixed, "", 0.5)
	w.llm("Trip/Nouveau dossier (2)", db.KindMixed, "", 0.5)
	w.llm("Trip/Corse", db.KindBlock, "Vacances", 0.7)
	w.llm("Trip/Taxes", db.KindBlock, "Impôts", 0.7)
	w.human("Trip/Decided", db.KindBlock, "Vacances")
	w.llm("Trip/proj", db.KindProject, "x", 0.9)
	w.llm("Elsewhere/IMG 2021-05", db.KindBlock, "Vacances", 0.5)
	return w
}

func TestSimilarSiblings(t *testing.T) {
	w := siblingsWorld(t)
	card := w.folder("Trip/IMG 2021-03")
	sims, err := w.store.Similar(context.Background(), w.sc, w.vincent, card)
	if err != nil {
		t.Fatal(err)
	}
	why := map[string]string{}
	for _, s := range sims {
		why[s.Path] = strings.Join(s.Why, "+")
	}
	// Same verdict (Corse), shared name pattern (IMG 2021-04, whose verdict differs): siblings only, no human-decided
	// folder, no project, nothing from another parent, nothing with a different verdict and another name.
	want := map[string]string{"Trip/Corse": "same_verdict", "Trip/IMG 2021-04": "name_pattern"}
	if !reflect.DeepEqual(why, want) {
		t.Fatalf("similar %v, want %v", why, want)
	}
	other := w.folder("Trip/Nouveau dossier")
	sims, _ = w.store.Similar(context.Background(), w.sc, w.vincent, other)
	if len(sims) != 1 || sims[0].Path != "Trip/Nouveau dossier (2)" || sims[0].Why[0] != "same_verdict" && sims[0].Why[0] != "name_pattern" {
		t.Fatalf("%+v", sims)
	}
}

func TestApplyingAVerdictToSimilarSiblingsIsOneBatchThatUndoes(t *testing.T) {
	w := siblingsWorld(t)
	ctx := context.Background()
	card, corse, apr := w.folder("Trip/IMG 2021-03"), w.folder("Trip/Corse"), w.folder("Trip/IMG 2021-04")
	taxes := w.folder("Trip/Taxes")
	// Only what /similar shows can be applied to.
	if _, err := w.store.Decide(ctx, w.sc, w.vincent, DecideRequest{Actions: []Action{{FolderID: card.ID, Action: "accept", ExpectedDecisionID: card.Class.DecisionID}}, ApplyToSimilarOf: card.ID, ApplyTo: []int64{taxes.ID}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a folder that is not similar: %v", err)
	}
	if _, err := w.store.Decide(ctx, w.sc, w.vincent, DecideRequest{Actions: []Action{{FolderID: card.ID, Action: "accept", ExpectedDecisionID: card.Class.DecisionID}}, ApplyToSimilarOf: 12345, ApplyTo: []int64{corse.ID}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a card that is not in the request: %v", err)
	}
	if w.humanRows() != 1 { // the one made by siblingsWorld
		t.Fatalf("a refused request wrote %d decisions", w.humanRows()-1)
	}
	res := w.decide(DecideRequest{Actions: []Action{{FolderID: card.ID, Action: "correct", Theme: "Voyages", ExpectedDecisionID: card.Class.DecisionID}}, ApplyToSimilarOf: card.ID, ApplyTo: []int64{corse.ID, apr.ID}})
	if len(res.Decisions) != 3 || res.Decisions[1].Action != "bulk" {
		t.Fatalf("%+v", res)
	}
	for _, p := range []string{"Trip/IMG 2021-03", "Trip/Corse", "Trip/IMG 2021-04"} {
		d := w.current(p)
		if d.Source != db.SrcHuman || d.Theme != "Voyages" || d.BatchID == nil || *d.BatchID != res.BatchID {
			t.Errorf("%s: %+v", p, d)
		}
	}
	if d := w.current("Trip/Corse"); d.Note != "bulk from home:Trip/IMG 2021-03" {
		t.Errorf("note: %q", d.Note)
	}
	if d := w.current("Trip/Taxes"); d.Source == db.SrcHuman {
		t.Error("a sibling that was not ticked was decided")
	}
	// Undo restores what was effective before.
	rep, err := w.store.UndoBatch(ctx, w.sc, w.vincent, res.BatchID)
	if err != nil || rep.Undone != 3 {
		t.Fatalf("%+v %v", rep, err)
	}
	if d := w.current("Trip/Corse"); d.Source != db.SrcLLM || d.Theme != "Vacances" {
		t.Errorf("the model's verdict is effective again: %+v", d)
	}
	if _, ok := byPath(w.queue(QueueFilter{}))["Trip/Corse"]; !ok {
		t.Error("an undone card is back in the queue")
	}
	if _, err := w.store.UndoBatch(ctx, w.sc, w.vincent, 424242); !errors.Is(err, ErrNotFound) {
		t.Errorf("%v", err)
	}
}

func TestACoveredFolderLeavesTheQueueAndIsCounted(t *testing.T) {
	w := household(t)
	before := len(w.queue(QueueFilter{Limit: 200}).Items)
	res := w.decide(DecideRequest{Actions: []Action{{FolderID: w.folder("Downloads").ID, Action: "correct", Kind: db.KindBlock, Theme: "Archives"}}})
	after := len(w.queue(QueueFilter{Limit: 200}).Items)
	if res.Covered != 1 || before-after != 2 { // Downloads itself and Divers 2021, which it covers
		t.Fatalf("covered %d, queue %d -> %d", res.Covered, before, after)
	}
}

func TestDecidingNeedsThePermissionOnTheFolder(t *testing.T) {
	w := household(t)
	ctx := context.Background()
	for _, g := range []db.NewGrant{
		{UserID: &w.partner, SourceID: w.home, Perms: []authz.Perm{authz.Browse}},
		{UserID: &w.partner, SourceID: w.home, Prefix: "Documents", Perms: []authz.Perm{authz.Decide}},
	} {
		if _, err := w.d.AddGrant(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	partner := w.scopeOf(w.partner)
	div, fac := w.folder("Downloads/Divers 2021"), w.folder("Documents/Factures")
	if _, err := w.store.Decide(ctx, partner, w.partner, DecideRequest{Actions: []Action{{FolderID: div.ID, Action: "accept", ExpectedDecisionID: div.Class.DecisionID}}}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("browse without decide: %v", err)
	}
	if _, err := w.store.Decide(ctx, partner, w.partner, DecideRequest{Actions: []Action{{FolderID: fac.ID, Action: "accept", ExpectedDecisionID: fac.Class.DecisionID}}}); err != nil {
		t.Fatal(err)
	}
	if d := w.current("Documents/Factures"); d.DecidedBy == nil || *d.DecidedBy != w.partner {
		t.Fatalf("%+v", d)
	}
	// The partner may not skip or decide what she cannot see at all.
	w.exec(`INSERT INTO grants (user_id, source_id, path_prefix, effect, permissions) VALUES ($1, $2, 'Misc', 'deny', ARRAY['browse', 'decide'])`, w.partner, w.home)
	partner = w.scopeOf(w.partner)
	if _, err := w.store.Decide(ctx, partner, w.partner, DecideRequest{Actions: []Action{{FolderID: w.folder("Misc/petit").ID, Action: "correct", Kind: db.KindMixed}}}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a hidden folder: %v", err)
	}
	if err := w.store.Skip(ctx, partner, w.partner, w.folder("Misc/petit").ID, true); !errors.Is(err, ErrNotFound) {
		t.Fatalf("%v", err)
	}
}

func TestTriageRejectsChangedVerdictAndRollsBackFailedBatch(t *testing.T) {
	w := household(t)
	ctx := context.Background()
	a, b := w.folder("Downloads/Divers 2021"), w.folder("Documents/Factures")
	card, err := w.store.Card(ctx, w.sc, w.vincent, a)
	if err != nil {
		t.Fatal(err)
	}
	req := DecideRequest{Actions: []Action{{FolderID: a.ID, Action: "accept", ExpectedDecisionID: card.Verdict.DecisionID}, {FolderID: b.ID, Action: "correct", Theme: "Bank", ExpectedDecisionID: b.Class.DecisionID}}}
	before := w.humanRows()
	w.llm(a.Path, db.KindBlock, "Replacement", 0.8)
	if _, err := w.store.Decide(ctx, w.sc, w.vincent, req); !errors.Is(err, ErrStaleCard) || w.humanRows() != before {
		t.Fatalf("stale acceptance: %v", err)
	}
	req.Actions[0].ExpectedDecisionID = w.current(a.Path).ID
	w.exec(`ALTER TABLE decisions ADD CONSTRAINT fail_second CHECK (source <> 'human' OR theme <> 'Bank')`)
	if res, err := w.store.Decide(ctx, w.sc, w.vincent, req); err == nil || res != nil {
		t.Fatalf("failed batch: %+v %v", res, err)
	}
	var actions int
	if err := w.d.Pool.QueryRow(ctx, `SELECT count(*) FROM triage_actions`).Scan(&actions); err != nil || actions != 0 || w.humanRows() != before {
		t.Fatalf("partial batch: actions=%d, error=%v", actions, err)
	}
	w.exec(`ALTER TABLE decisions DROP CONSTRAINT fail_second`)
	res := w.decide(req)
	if res.Decisions[0].Theme != "Replacement" || len(res.Decisions) != 2 {
		t.Fatalf("retry: %+v", res)
	}
}

func TestACorrectionThatKeepsPartOfTheVerdictNeedsTheReviewedOne(t *testing.T) {
	w := household(t)
	ctx := context.Background()
	a := w.folder("Downloads/Divers 2021")
	if _, err := w.store.Decide(ctx, w.sc, w.vincent, DecideRequest{Actions: []Action{{FolderID: a.ID, Action: "correct", Theme: "Voyages"}}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("the kind would come from a verdict nobody named: %v", err)
	}
	reviewed := a.Class.DecisionID
	w.llm(a.Path, db.KindProject, "Replacement", 0.8)
	before := w.humanRows()
	if _, err := w.store.Decide(ctx, w.sc, w.vincent, DecideRequest{Actions: []Action{{FolderID: a.ID, Action: "correct", Theme: "Voyages", ExpectedDecisionID: reviewed}}}); !errors.Is(err, ErrStaleCard) || w.humanRows() != before {
		t.Fatalf("a kind taken from a verdict the person did not see: %v", err)
	}
	// A correction that says everything depends on no earlier verdict.
	if _, err := w.store.Decide(ctx, w.sc, w.vincent, DecideRequest{Actions: []Action{{FolderID: a.ID, Action: "correct", Kind: db.KindBlock, Theme: "Voyages"}}}); err != nil {
		t.Fatal(err)
	}
}

func TestOverlappingSubmissionsOfOneCardRecordOneDecision(t *testing.T) {
	w := household(t)
	a := w.folder("Downloads/Divers 2021")
	req := DecideRequest{Actions: []Action{{FolderID: a.ID, Action: "accept", ExpectedDecisionID: a.Class.DecisionID}}}
	before := w.humanRows()
	// Hold the first submission after it locked the folder, inside its transaction.
	barrier := testdb.Hold(t, w.d.Pool, `BEFORE INSERT ON decisions FOR EACH ROW WHEN (NEW.source = 'human')`)
	results := make(chan error, 2)
	submit := func() {
		_, err := w.store.Decide(context.Background(), w.sc, w.vincent, req)
		results <- err
	}
	go submit()
	barrier.Wait(1)
	go submit() // a repeated key press: it waits for the folder lock
	barrier.Wait(2)
	barrier.Release()
	var stale, ok int
	for range 2 {
		switch err := <-results; {
		case err == nil:
			ok++
		case errors.Is(err, ErrStaleCard):
			stale++
		default:
			t.Fatal(err)
		}
	}
	var batches int
	if err := w.d.Pool.QueryRow(context.Background(), `SELECT count(DISTINCT batch_id) FROM triage_actions`).Scan(&batches); err != nil {
		t.Fatal(err)
	}
	if ok != 1 || stale != 1 || w.humanRows() != before+1 || batches != 1 {
		t.Fatalf("accepted %d, stale %d, human decisions %d (was %d), batches %d", ok, stale, w.humanRows(), before, batches)
	}
}

func TestStats(t *testing.T) {
	w := household(t)
	div, fac, petit := w.folder("Downloads/Divers 2021"), w.folder("Documents/Factures"), w.folder("Misc/petit")
	res := w.decide(DecideRequest{Actions: []Action{{FolderID: div.ID, Action: "accept", ExpectedDecisionID: div.Class.DecisionID}, {FolderID: fac.ID, Action: "correct", Theme: "Banque", ExpectedDecisionID: fac.Class.DecisionID}, {FolderID: petit.ID, Action: "correct", Kind: db.KindMixed}}})
	if _, err := w.store.UndoBatch(context.Background(), w.sc, w.vincent, res.BatchID); err != nil {
		t.Fatal(err)
	}
	w.decide(DecideRequest{Actions: []Action{{FolderID: div.ID, Action: "accept", ExpectedDecisionID: div.Class.DecisionID}}})
	st, err := w.store.Stats(context.Background(), w.sc, w.vincent, "", time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Users) != 1 {
		t.Fatalf("%+v", st.Users)
	}
	u := st.Users[0]
	if u.User != "vincent" || u.Decisions != 4 || u.Accepts != 2 || u.Corrections != 2 || u.Batches != 2 || u.ActiveMinutes < 1 || u.CorrectionRate != 0.5 || u.UndoRate != 0.75 || u.DecisionsPerMinute <= 0 {
		t.Errorf("%+v", u)
	}
	if st.Coverage.Bytes == 0 || st.Coverage.DecidedBytes == 0 || st.Coverage.DecidedBytes >= st.Coverage.Bytes {
		t.Errorf("coverage %+v", st.Coverage)
	}
	// Someone else's counts are not yours to see.
	if st2, _ := w.store.Stats(context.Background(), w.scopeOf(w.partner), w.partner, "", time.Now().Add(-time.Hour)); len(st2.Users) != 0 {
		t.Errorf("%+v", st2.Users)
	}
}

// Every Store method that reads or changes what a user may see takes the caller's Scope.
func TestStoreMethodsTakeAScope(t *testing.T) {
	scopeType := reflect.TypeOf(authz.Scope{})
	filterType := reflect.TypeOf(QueueFilter{})
	typ := reflect.TypeOf(&Store{})
	for i := 0; i < typ.NumMethod(); i++ {
		m := typ.Method(i)
		ok := false
		for j := 1; j < m.Type.NumIn(); j++ {
			if in := m.Type.In(j); in == scopeType || in == filterType {
				ok = true
			}
		}
		if !ok {
			t.Errorf("Store.%s takes no authz.Scope", m.Name)
		}
	}
	_ = fmt.Sprint
}

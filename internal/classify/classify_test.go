package classify

import (
	"bytes"
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fakellm"
	"github.com/VincentChalnot/cafi/internal/fixtures"
)

// ---- the whole tree, bottom-up -------------------------------------------------

func TestClassifiesTheFixtureTreeBottomUp(t *testing.T) {
	s := newFixtures(t, "", false)
	s.fake.SetDefault(oracle(s.m, nil))
	queued := s.enqueue("", false)
	if queued == 0 {
		t.Fatal("nothing queued")
	}
	n := s.drain()
	if int64(n) != queued {
		t.Fatalf("classified %d of %d queued folders", n, queued)
	}
	counts, _ := s.d.ClassifyCounts(context.Background())
	if counts[db.ClassifyDone] != queued || len(counts) != 1 {
		t.Fatalf("queue: %v", counts)
	}

	// Against an oracle that reads the manifest the pipeline must lose nothing:
	// every labelled directory gets its kind and its theme.
	rep, err := Evaluate(context.Background(), s.d, s.src, s.m, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	rep.Print(&out, 20)
	if rep.KindCorrect != rep.Nodes || rep.ThemeAgree != rep.ThemeNodes || rep.ThemeNodes == 0 {
		t.Fatalf("evaluation against an oracle:\n%s", out.String())
	}
	if rep.Confusion["mixed"]["mixed"] == 0 || rep.Confusion["project"]["project"] == 0 || rep.Confusion["thematic_block"]["thematic_block"] == 0 {
		t.Errorf("the fixture tree should hold the three kinds:\n%s", out.String())
	}

	// Children are decided before their parents: a parent's decision comes later
	// than every decision of the folders below it.
	rows, err := s.d.Pool.Query(context.Background(), `
		SELECT p.path, c.path FROM decisions p JOIN decisions c ON c.source_id = p.source_id AND c.node_type = 'folder' AND p.node_type = 'folder'
		 AND p.source = 'llm' AND c.source = 'llm' AND c.path LIKE (CASE WHEN p.path = '' THEN '' ELSE p.path || '/' END) || '%' AND c.path <> p.path
		 WHERE c.id > p.id LIMIT 3`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var p, c string
		_ = rows.Scan(&p, &c)
		t.Errorf("%q was decided before its descendant %q", p, c)
	}
	rows.Close()

	// A project root is a marker decision first and a model decision on top; what
	// is inside a project is not classified at all.
	for _, p := range s.m.Projects() {
		if p.Project == nil || !p.Project.MarkerDetectable || p.Project.Confidence != fixtures.ConfidenceHigh || strings.Contains(p.Path[1:], "/") && p.Kind != "project" {
			continue
		}
		cur := s.current(p.Path)
		if cur == nil || cur.Kind != db.KindProject {
			t.Errorf("project %s: %+v", p.Path, cur)
		}
	}
	for _, dir := range s.m.Dirs {
		if dir.InsideProject != "" && !dir.Excluded {
			if cur := s.current(dir.Path); cur != nil {
				t.Errorf("%s is inside project %s and must not be classified: %+v", dir.Path, dir.InsideProject, cur)
			}
		}
	}
	// Files of a mixed folder are classified in batches with the folder context.
	var fileDecisions int
	_ = s.d.Pool.QueryRow(context.Background(), `SELECT count(*) FROM decisions WHERE node_type = 'file'`).Scan(&fileDecisions)
	if fileDecisions == 0 {
		t.Error("the files of the mixed folders were not classified")
	}
	// Coherence is stored for every classified folder.
	var cohRows int
	_ = s.d.Pool.QueryRow(context.Background(), `SELECT count(*) FROM coherence`).Scan(&cohRows)
	if int64(cohRows) != queued {
		t.Errorf("coherence rows: %d, folders: %d", cohRows, queued)
	}
}

func TestAskingAgainIsIdempotent(t *testing.T) {
	s := newFixtures(t, "", false)
	s.fake.SetDefault(oracle(s.m, nil))
	s.enqueue("", false)
	s.drain()
	calls, rows := s.chatCount(), s.decisionRows()

	// Same prompt, same model, same input: nothing is asked and nothing is added.
	s.enqueue("", true)
	s.drain()
	if got := s.chatCount(); got != calls {
		t.Errorf("a second run asked the model %d more times", got-calls)
	}
	if got := s.decisionRows(); got != rows {
		t.Errorf("a second run added %d decision rows", got-rows)
	}
	// A plain enqueue of folders that are done is a no-op too.
	if n := s.enqueue("", false); n != 0 {
		t.Errorf("re-enqueued %d done folders", n)
	}
}

// ---- the endpoint comes and goes ----------------------------------------------

func smallTree(s *stack) {
	s.add(
		seed{"Factures/EDF", "facture-edf-2021-01.pdf", 1609459200, 1000, "application/pdf"},
		seed{"Factures/EDF", "facture-edf-2021-02.pdf", 1612137600, 1000, "application/pdf"},
		seed{"Factures/Eau", "facture-eau-2021.pdf", 1609459200, 1000, "application/pdf"},
		seed{"Vrac", "a.txt", 1500000000, 10, ""},
		seed{"Vrac", "b.jpg", 1400000000, 10, "image/jpeg"},
	)
}

func answer(kind, theme string, conf float64) fakellm.Reply {
	return fakellm.Reply{JSON: map[string]any{"kind": kind, "theme": theme, "confidence": conf, "reasons": []string{"because"}}}
}

func TestACutRequestPutsTheFolderBackAndNothingIsLost(t *testing.T) {
	s := newEmpty(t, "", false)
	smallTree(s)
	s.enqueue("Factures/EDF", false)
	s.fake.Script(fakellm.Reply{Fault: fakellm.FaultCutMidResponse, JSON: map[string]any{"kind": "mixed"}})
	s.fake.SetDefault(func(*fakellm.ChatRequest) fakellm.Reply { return answer("thematic_block", "Factures", 0.9) })

	did, err := s.svc.Step(context.Background())
	if !did || err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("step: %v %v", did, err)
	}
	if s.current("Factures/EDF") != nil {
		t.Error("a decision was recorded from a cut response")
	}
	c, _ := s.d.ClassifyCounts(context.Background())
	if c[db.ClassifyPending] != 1 || c[db.ClassifyFailed] != 0 {
		t.Errorf("the folder must be pending again, nothing failed: %v", c)
	}
	var attempts int
	_ = s.d.Pool.QueryRow(context.Background(), `SELECT attempts FROM classify_queue WHERE path = 'Factures/EDF'`).Scan(&attempts)
	if attempts != 0 {
		t.Errorf("a cut counted as an attempt: %d", attempts)
	}
	// The same work done again gives the decision, once.
	s.drain()
	if d := s.current("Factures/EDF"); d == nil || d.Kind != db.KindBlock || d.Theme != "Factures" {
		t.Errorf("after the retry: %+v", d)
	}
}

func TestAnAbsentEndpointIsWaitedForNeverFailed(t *testing.T) {
	s := newEmpty(t, "", false)
	smallTree(s)
	s.enqueue("", false)
	s.fake.SetDefault(func(*fakellm.ChatRequest) fakellm.Reply { return answer("thematic_block", "Factures", 0.9) })
	s.fake.SetAvailable(false)

	// Not wanting to wait: reported, folder untouched.
	if _, err := s.svc.Drain(context.Background(), false); err == nil {
		t.Fatal("Drain should report the absent endpoint")
	}
	c, _ := s.d.ClassifyCounts(context.Background())
	if c[db.ClassifyFailed] != 0 || c[db.ClassifyPending] == 0 {
		t.Fatalf("queue after an absent endpoint: %v", c)
	}

	// The dashboard can tell: the last worker saw the endpoint down.
	if st, err := s.d.GetLLMState(context.Background(), s.owner()); err != nil || st == nil || st.State != "down" || st.LastError == nil {
		t.Errorf("state after an absent endpoint: %+v %v", st, err)
	}

	// Waiting: it polls and carries on when the endpoint appears.
	var done atomic.Int32
	go func() {
		n, err := s.svc.Drain(context.Background(), true)
		if err != nil {
			t.Error(err)
		}
		done.Store(int32(n) + 1)
	}()
	time.Sleep(300 * time.Millisecond)
	if done.Load() != 0 {
		t.Fatal("finished while the endpoint was absent")
	}
	s.fake.SetAvailable(true)
	deadline := time.Now().Add(10 * time.Second)
	for done.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if done.Load() == 0 {
		t.Fatal("did not resume when the endpoint came back")
	}
	c, _ = s.d.ClassifyCounts(context.Background())
	if c[db.ClassifyDone] == 0 || c[db.ClassifyPending] != 0 || c[db.ClassifyFailed] != 0 {
		t.Errorf("after the endpoint came back: %v", c)
	}
	if s.current("Factures/EDF") == nil {
		t.Error("no decision")
	}
	if st, _ := s.d.GetLLMState(context.Background(), s.owner()); st == nil || st.State != "up" || st.LastOKAt == nil || st.Endpoint == nil || strings.Contains(*st.Endpoint, "?") {
		t.Errorf("state once the endpoint is back: %+v", st)
	}
}

func TestAnInvalidAnswerIsRetriedOnceThenMarkedToReview(t *testing.T) {
	s := newEmpty(t, "", false)
	smallTree(s)
	s.enqueue("Factures/EDF", false)

	// Unusable once, then good: the second try is the decision.
	s.fake.Script(fakellm.Invalid(), answer("thematic_block", "Factures", 0.8))
	s.drain()
	d := s.current("Factures/EDF")
	if d == nil || d.Kind != db.KindBlock || d.NeedsReview || s.chatCount() != 2 {
		t.Fatalf("one retry: %+v after %d requests", d, s.chatCount())
	}
	reqs := s.fake.ChatRequests()
	if !strings.Contains(reqs[1].Messages[1].Content, "Your previous answer was rejected") {
		t.Error("the retry does not tell the model what was wrong")
	}

	// An answer cut by the token limit is asked again with twice the budget: the
	// same request would be cut at the same place.
	if reqs[0].MaxTokens == nil || reqs[1].MaxTokens == nil || *reqs[1].MaxTokens != 2**reqs[0].MaxTokens {
		t.Errorf("budgets: %v then %v", reqs[0].MaxTokens, reqs[1].MaxTokens)
	}

	// Unusable twice: marked to review, not guessed, not failed, and no third try.
	s2 := newEmpty(t, "", false)
	smallTree(s2)
	s2.enqueue("Factures/EDF", false)
	s2.fake.Script(fakellm.Invalid(), answer("thematic_block", "", 0.8)) // valid JSON, but a block without a theme
	s2.drain()
	d = s2.current("Factures/EDF")
	if d == nil || d.Kind != db.KindUnknown || !d.NeedsReview || d.Source != db.SrcLLM || !strings.Contains(d.Note, "theme") || s2.chatCount() != 2 {
		t.Fatalf("two unusable answers: %+v after %d requests", d, s2.chatCount())
	}
	c, _ := s2.d.ClassifyCounts(context.Background())
	if c[db.ClassifyDone] != 1 || c[db.ClassifyFailed] != 0 {
		t.Errorf("queue: %v", c)
	}
	// A later run (the endpoint may have been fixed) tries again: an unknown is not a verdict.
	s2.fake.SetDefault(func(*fakellm.ChatRequest) fakellm.Reply { return answer("thematic_block", "Factures", 0.8) })
	s2.enqueue("Factures/EDF", true)
	s2.drain()
	if d := s2.current("Factures/EDF"); d.Kind != db.KindBlock {
		t.Errorf("after trying again: %+v", d)
	}
}

func TestARejectedRequestFailsTheFolderAfterTheAttempts(t *testing.T) {
	s := newEmpty(t, "[classify]\nmax_attempts = 2\n", false)
	smallTree(s)
	s.enqueue("Factures/EDF", false)
	s.fake.Script(fakellm.Reply{Status: 400, Fault: fakellm.FaultHTTPError})
	s.fake.SetDefault(func(*fakellm.ChatRequest) fakellm.Reply {
		return fakellm.Reply{Status: 400, Fault: fakellm.FaultHTTPError}
	})
	if _, err := s.svc.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The retry is delayed; make it due.
	_, _ = s.d.Pool.Exec(context.Background(), `UPDATE classify_queue SET available_after = now()`)
	if _, err := s.svc.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	c, _ := s.d.ClassifyCounts(context.Background())
	if c[db.ClassifyFailed] != 1 {
		t.Errorf("queue: %v", c)
	}
}

// ---- humans win ----------------------------------------------------------------

func TestAHumanDecisionWinsAndTeachesSimilarFolders(t *testing.T) {
	s := newEmpty(t, "", true, fakellm.WithEmbeddingConcepts([]string{"facture", "factures", "edf", "eau", "invoice"}))
	smallTree(s)
	ctx := context.Background()
	s.fake.SetDefault(folderOnly(func(*fakellm.ChatRequest) fakellm.Reply { return answer("mixed", "", 0.6) }))

	if _, err := s.svc.Correct(ctx, 1, s.src, db.NodeFolder, "Factures/EDF", db.KindBlock, "Factures d'énergie", "the owner keeps energy bills together"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.svc.Correct(ctx, 1, s.src, db.NodeFolder, "Factures/EDF", "nonsense", "x", ""); err == nil {
		t.Error("an invalid kind was accepted")
	}
	s.enqueue("", false)
	s.drain()

	d := s.current("Factures/EDF")
	if d.Source != db.SrcHuman || d.Theme != "Factures d'énergie" {
		t.Fatalf("a model decision beat a human one: %+v", d)
	}
	var llmRows int
	_ = s.d.Pool.QueryRow(ctx, `SELECT count(*) FROM decisions WHERE path = 'Factures/EDF' AND source = 'llm'`).Scan(&llmRows)
	if llmRows != 0 {
		t.Errorf("the model was asked about a folder a human decided: %d rows", llmRows)
	}

	// The correction is the example offered for the similar folder.
	var withExample string
	for _, r := range s.fake.ChatRequests() {
		if p, ok := folderPathOf(r); ok && p == "Factures/Eau" {
			withExample = r.Messages[1].Content
		}
	}
	if !strings.Contains(withExample, `"corrected_examples":[{"folder":"Factures/EDF","kind":"thematic_block","theme":"Factures d'énergie"`) {
		t.Errorf("the correction is not offered as an example:\n%s", withExample)
	}
	// Without embeddings the tree still provides the example (nearest by path).
	s2 := newEmpty(t, "", false)
	smallTree(s2)
	if _, err := s2.svc.Correct(ctx, 1, s2.src, db.NodeFolder, "Factures/EDF", db.KindBlock, "Factures", ""); err != nil {
		t.Fatal(err)
	}
	s2.fake.SetDefault(folderOnly(func(*fakellm.ChatRequest) fakellm.Reply { return answer("mixed", "", 0.6) }))
	s2.enqueue("Factures/Eau", false)
	s2.drain()
	if got := s2.fake.ChatRequests()[0].Messages[1].Content; !strings.Contains(got, `"corrected_examples"`) || !strings.Contains(got, "Factures/EDF") {
		t.Errorf("tree-proximity example missing:\n%s", got)
	}
}

// ---- two prompts on the same folders ------------------------------------------

func TestReclassifyingWithANewPromptKeepsBothAndComparesThem(t *testing.T) {
	s := newFixtures(t, "", false)
	prefix := "Projets"
	s.fake.SetDefault(oracle(s.m, nil))
	s.enqueue(prefix, false)
	s.drain()
	first := s.svc.Prompts.Folder.Version

	// A new prompt, in the instance's override directory, answered worse by the model.
	dir := t.TempDir()
	writeFile(t, dir+"/folder.md", "version: folder.9\n---\nYou classify folders. Be terse.\n")
	s.cfg.LLM.PromptsDir = dir
	svc2, err := New(s.d, s.svc.LLM, nil, s.cfg, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(svc2.Prompts.Folder.Version, "folder.9+local.") || svc2.Prompts.Files.Version != s.svc.Prompts.Files.Version {
		t.Fatalf("versions: %q %q", svc2.Prompts.Folder.Version, svc2.Prompts.Files.Version)
	}
	s.svc = svc2
	s.fake.SetDefault(oracle(s.m, map[string]string{"Projets/outils-java": "mixed"}))
	n, err := svc2.Reclassify(context.Background(), s.src, prefix)
	if err != nil || n == 0 {
		t.Fatal(n, err)
	}
	s.drain()

	cmp, err := svc2.Compare(context.Background(), s.src, prefix, first, svc2.Prompts.Folder.Version)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	cmp.Print(&out, 10)
	if cmp.Common == 0 || cmp.KindSame != cmp.Common-1 || len(cmp.Different) != 1 || cmp.Different[0].Path != "Projets/outils-java" ||
		cmp.Different[0].A.Kind != db.KindProject || cmp.Different[0].B.Kind != db.KindMixed {
		t.Errorf("comparison:\n%s", out.String())
	}
	// Both verdicts stay on record; the latest is the effective one.
	var versions int
	_ = s.d.Pool.QueryRow(context.Background(), `SELECT count(DISTINCT prompt_version) FROM decisions WHERE path = 'Projets/outils-java' AND source = 'llm'`).Scan(&versions)
	if versions != 2 || s.current("Projets/outils-java").Kind != db.KindMixed {
		t.Errorf("versions on record: %d", versions)
	}
	// The decisions table is append-only.
	if _, err := s.d.Pool.Exec(context.Background(), `UPDATE decisions SET theme = 'x'`); err == nil {
		t.Error("a decision was rewritten")
	}
}

// ---- the evaluation harness ----------------------------------------------------

func TestTheEvaluationHarnessReportsAWrongModel(t *testing.T) {
	s := newFixtures(t, "", false)
	var wrong string
	for _, dir := range s.m.Dirs {
		if dir.Kind == fixtures.KindThematicBlock && !dir.Excluded {
			wrong = dir.Path
			break
		}
	}
	s.fake.SetDefault(oracle(s.m, map[string]string{wrong: "mixed"}))
	s.enqueue("", false)
	s.drain()
	rep, err := Evaluate(context.Background(), s.d, s.src, s.m, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.KindCorrect != rep.Nodes-1 || rep.Confusion[db.KindBlock][db.KindMixed] != 1 || len(rep.Misses) == 0 || rep.Misses[0].Path != wrong {
		var out bytes.Buffer
		rep.Print(&out, 10)
		t.Errorf("report for a model wrong on %q:\n%s", wrong, out.String())
	}
}

func writeFile(t *testing.T, p, content string) {
	t.Helper()
	if err := osWriteFile(p, content); err != nil {
		t.Fatal(err)
	}
}

// ---- an imperfect model ---------------------------------------------------------

// The oracle of internal/fakellm, with its noise on, gives a pipeline what the review screens exist for:
// wrong verdicts, unsure ones, folders to review, synonyms of a theme; and the same seed gives the same
// answers again.
func TestAnImperfectModelGivesReviewSomethingToDo(t *testing.T) {
	opts := fakellm.OracleOptions{Seed: 42, DisagreeRate: 0.2, LowConfidenceRate: 0.25, AliasRate: 0.3, InvalidRate: 0.1}
	run := func() (rep *EvalReport, unsure, review int) {
		s := newFixtures(t, "", false)
		s.fake.UseOracle(fakellm.NewOracle(s.m, opts))
		queued := s.enqueue("", false)
		if n := s.drain(); int64(n) != queued {
			t.Fatalf("classified %d of %d queued folders", n, queued)
		}
		rep, err := Evaluate(context.Background(), s.d, s.src, s.m, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.d.Pool.QueryRow(context.Background(), `
			SELECT count(*) FILTER (WHERE confidence < 0.6), count(*) FILTER (WHERE needs_review)
			  FROM decisions WHERE node_type = 'folder' AND source = 'llm'`).Scan(&unsure, &review); err != nil {
			t.Fatal(err)
		}
		return rep, unsure, review
	}
	rep, unsure, review := run()
	wrong := rep.Nodes - rep.KindCorrect
	if wrong == 0 || wrong > rep.Nodes/2 {
		t.Errorf("%d of %d folders have the wrong kind: want some, but not most", wrong, rep.Nodes)
	}
	if unsure == 0 || review == 0 {
		t.Errorf("%d unsure decisions, %d to review: want both", unsure, review)
	}
	if rep.ThemeAgree == 0 {
		t.Error("no theme agrees with the manifest")
	}

	again, unsure2, review2 := run()
	if again.KindCorrect != rep.KindCorrect || again.ThemeAgree != rep.ThemeAgree || unsure2 != unsure || review2 != review {
		t.Errorf("a second run with the same seed differs: kinds %d/%d, themes %d/%d, unsure %d/%d, review %d/%d",
			again.KindCorrect, rep.KindCorrect, again.ThemeAgree, rep.ThemeAgree, unsure2, unsure, review2, review)
	}
}

// What the demo's `done` state relies on: after a consolidation, folders classified later bring labels that wait for
// the next one, and the labels the model words as aliases of a theme ("Voyages" for "Voyage au Japon") join the
// category of the theme because the fake embeddings know the manifest's labels.
func TestLabelsClassifiedAfterAConsolidationWaitForTheNextOne(t *testing.T) {
	s := newFixtures(t, "", true)
	s.fake.UseOracle(fakellm.NewOracle(s.m, fakellm.OracleOptions{Seed: 42, AliasRate: 0.6}))
	ctx := context.Background()
	owner, err := s.d.SourceOwner(ctx, s.src)
	if err != nil {
		t.Fatal(err)
	}
	// The top-level folder with the most thematic blocks is classified last.
	blocks := map[string]int{}
	tops := map[string]bool{}
	for _, d := range s.m.Dirs {
		if d.Path == "" || d.Kind == "" {
			continue
		}
		top := strings.SplitN(d.Path, "/", 2)[0]
		tops[top] = true
		if d.Kind == fixtures.KindThematicBlock {
			blocks[top]++
		}
	}
	late := ""
	for top, n := range blocks {
		if n > blocks[late] || (n == blocks[late] && top < late) {
			late = top
		}
	}
	if late == "" {
		t.Fatal("the fixtures have no thematic block")
	}
	for top := range tops {
		if top != late {
			s.enqueue(top, false)
		}
	}
	s.drain()
	first, err := s.svc.Consolidate(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	if first.Labels == 0 || first.Labels != first.Attached+first.NewCategories {
		t.Fatalf("first consolidation: %+v", first)
	}
	if again, _ := s.svc.Consolidate(ctx, owner); again.Attached+again.NewCategories != 0 {
		t.Fatalf("a second consolidation with nothing new does something: %+v", again)
	}

	s.enqueue(late, false)
	s.drain()
	second, err := s.svc.Consolidate(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	if second.Attached+second.NewCategories == 0 {
		t.Fatalf("the labels of %q, classified after the consolidation, have nothing to consolidate: %+v", late, second)
	}
	if second.Attached == 0 {
		t.Fatalf("none of the labels of %q joined an existing category: %+v", late, second)
	}
}

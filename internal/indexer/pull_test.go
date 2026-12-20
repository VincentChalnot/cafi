package indexer

import (
	"context"
	"encoding/hex"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/zeebo/blake3"
)

func sum(b []byte) string {
	h := blake3.Sum256(b)
	return hex.EncodeToString(h[:])
}

// fakeClient is the client end of a Sync stream, scripted per blob.
type fakeClient struct {
	t        *testing.T
	toClient chan *cafiv1.ServerMessage
	toServer chan *cafiv1.ClientMessage
	closed   chan struct{}
	once     sync.Once

	mu       sync.Mutex
	files    map[string][]byte // blake3 -> bytes the client holds (what it sends)
	behavior map[string]string // blake3 -> "" (serve) | "stall" | "drop" | "busy" | "notfound" | "toolarge" | "changed" | "cancel-ack"
	requests []*cafiv1.PullRequest
	cancels  []string
	stopped  bool
}

func newFakeClient(t *testing.T) *fakeClient {
	c := &fakeClient{t: t, toClient: make(chan *cafiv1.ServerMessage, 64), toServer: make(chan *cafiv1.ClientMessage, 64),
		closed: make(chan struct{}), files: map[string][]byte{}, behavior: map[string]string{}}
	go c.loop()
	return c
}

// Stream implementation (the server's view).
func (c *fakeClient) Send(m *cafiv1.ServerMessage) error {
	select {
	case c.toClient <- m:
		return nil
	case <-c.closed:
		return io.ErrClosedPipe
	}
}

func (c *fakeClient) Recv() (*cafiv1.ClientMessage, error) {
	select {
	case m := <-c.toServer:
		return m, nil
	case <-c.closed:
		return nil, io.EOF
	}
}

func (c *fakeClient) close() { c.once.Do(func() { close(c.closed) }) }

func (c *fakeClient) send(m *cafiv1.ClientMessage) {
	select {
	case c.toServer <- m:
	case <-c.closed:
	}
}

func (c *fakeClient) fail(id string, code cafiv1.PullErrorCode, msg string) {
	c.send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobError{BlobError: &cafiv1.BlobError{RequestId: id, Code: code, Message: msg}}})
}

func (c *fakeClient) loop() {
	for {
		select {
		case <-c.closed:
			return
		case m := <-c.toClient:
			switch msg := m.GetMessage().(type) {
			case *cafiv1.ServerMessage_Stop:
				c.mu.Lock()
				c.stopped = true
				c.mu.Unlock()
			case *cafiv1.ServerMessage_CancelPull:
				c.mu.Lock()
				c.cancels = append(c.cancels, msg.CancelPull.GetRequestId())
				c.mu.Unlock()
				c.fail(msg.CancelPull.GetRequestId(), cafiv1.PullErrorCode_PULL_ERROR_CANCELLED, "cancelled")
			case *cafiv1.ServerMessage_PullRequest:
				c.mu.Lock()
				c.requests = append(c.requests, msg.PullRequest)
				c.mu.Unlock()
				go c.serve(msg.PullRequest)
			}
		}
	}
}

func (c *fakeClient) serve(req *cafiv1.PullRequest) {
	c.mu.Lock()
	data, behavior := c.files[req.GetBlake3()], c.behavior[req.GetBlake3()]
	c.mu.Unlock()
	id := req.GetRequestId()
	switch behavior {
	case "stall":
		return
	case "busy":
		c.fail(id, cafiv1.PullErrorCode_PULL_ERROR_BUSY, "busy")
		return
	case "notfound":
		c.fail(id, cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND, "gone")
		return
	case "toolarge":
		c.fail(id, cafiv1.PullErrorCode_PULL_ERROR_TOO_LARGE, "too large")
		return
	case "changed":
		data = append([]byte("CHANGED:"), data...)
	}
	for off := 0; off < len(data); off += 4 {
		end := min(off+4, len(data))
		c.send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobChunk{BlobChunk: &cafiv1.BlobChunk{RequestId: id, Offset: uint64(off), Data: data[off:end]}}})
		if behavior == "drop" && off >= 4 {
			c.close() // the connection dies mid-transfer
			return
		}
	}
	c.send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobEnd{BlobEnd: &cafiv1.BlobEnd{RequestId: id, TotalSize: uint64(len(data)), Blake3: sum(data)}}})
}

func (c *fakeClient) requested() []*cafiv1.PullRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*cafiv1.PullRequest(nil), c.requests...)
}

func (c *fakeClient) wasStopped() bool {
	for range 100 { // the fake handles messages asynchronously
		c.mu.Lock()
		stopped := c.stopped
		c.mu.Unlock()
		if stopped {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// remoteEnv is an env with a remote source "nas" whose files only exist in the
// fake client.
type remoteEnv struct {
	*env
	nas    int
	client *fakeClient
}

func newRemoteEnv(t *testing.T, toml string, mutate ...func(*Options)) *remoteEnv {
	t.Helper()
	e := newEnv(t, toml, mutate...)
	nas, err := e.d.CreateSource(context.Background(), e.user, "nas", db.StrategyRemote, nil)
	if err != nil {
		t.Fatal(err)
	}
	return &remoteEnv{env: e, nas: nas, client: newFakeClient(t)}
}

// remoteFile records a file of the remote source and gives its bytes to the client.
func (r *remoteEnv) remoteFile(folder, name, content string) (blob int, hash string) {
	r.t.Helper()
	hash = sum([]byte(content))
	r.client.mu.Lock()
	r.client.files[hash] = []byte(content)
	r.client.mu.Unlock()
	return r.record(r.nas, folder, name, hash, "text/plain; charset=utf-8", int64(len(content)), 1700000000), hash
}

func (r *remoteEnv) session() Session {
	return Session{Sources: map[string]int{"nas": r.nas}, MaxConcurrent: 2}
}

func (r *remoteEnv) drain(sess Session) error {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return r.svc.Puller().Drain(ctx, r.client, sess)
}

const remoteConfig = basicConfig + `
[pull]
concurrency = 2
stall_timeout = "400ms"
`

func (r *remoteEnv) stagedFiles() []string {
	es, _ := os.ReadDir(r.staging.Dir())
	var out []string
	for _, e := range es {
		out = append(out, e.Name())
	}
	return out
}

func TestRemoteBlobsArePulledVerifiedExtractedAndPurged(t *testing.T) {
	r := newRemoteEnv(t, remoteConfig)
	a, ha := r.remoteFile("Documents", "a.txt", "Facture EDF de mars, 84 euros.\n")
	b, hb := r.remoteFile("Documents", "b.txt", strings.Repeat("longer content, ", 40)+"\n")
	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	if !r.client.wasStopped() {
		t.Error("no Stop at the end of the session")
	}
	// Smaller first, each request carries what the client needs.
	reqs := r.client.requested()
	if len(reqs) != 2 || reqs[0].GetBlake3() != ha || reqs[1].GetBlake3() != hb {
		t.Fatalf("requests: %v", reqs)
	}
	q := reqs[0]
	if q.GetSourceCode() != "nas" || q.GetPathHint() != "Documents/a.txt" || q.GetSize() != uint64(len("Facture EDF de mars, 84 euros.\n")) || q.GetChunkSize() != 512<<10 || q.GetRequestId() == "" {
		t.Errorf("request: %v", q)
	}
	// Verified bytes wait under the specific transfer's unique key.
	for blob, hash := range map[int]string{a: ha, b: hb} {
		if row := r.row(blob); row.Status != db.QueueStaged {
			t.Errorf("blob %d: %+v", blob, row)
		}
		var key string
		if err := r.d.Pool.QueryRow(context.Background(), `SELECT claim_id FROM index_queue WHERE blob_id=$1`, blob).Scan(&key); err != nil {
			t.Fatal(err)
		}
		if p, ok := r.staging.Path(key); !ok {
			t.Errorf("blob %d not staged", blob)
		} else if data, _ := os.ReadFile(p); sum(data) != hash {
			t.Errorf("staged bytes of blob %d do not hash to %s", blob, hash)
		}
	}
	// The workers process them and purge the staging area.
	if n := r.run(); n != 2 {
		t.Fatalf("processed %d", n)
	}
	if got := r.content(a); len(got) != 1 || !strings.HasPrefix(got[0], "plaintext#0:Facture EDF de mars") {
		t.Errorf("content: %q", got)
	}
	if row := r.row(a); row.Status != db.QueueDone {
		t.Errorf("row: %+v", row)
	}
	if left := r.stagedFiles(); len(left) != 0 || r.staging.Used() != 0 {
		t.Errorf("staging not purged: %v (%d bytes)", left, r.staging.Used())
	}
}

func TestBytesThatDoNotMatchTheHashAreNeverStaged(t *testing.T) {
	r := newRemoteEnv(t, remoteConfig)
	blob, hash := r.remoteFile("Documents", "a.txt", "original bytes here\n")
	r.client.behavior[hash] = "changed"
	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	row := r.row(blob)
	// More bytes than the index says: refused as they arrive.
	if row.Status != db.QueuePending || row.Attempts != 1 || !strings.Contains(row.LastError, "announced") {
		t.Errorf("row: %+v", row)
	}
	if errs := r.errorsOf(blob); len(errs) != 1 {
		t.Errorf("errors: %v", errs)
	}
	if left := r.stagedFiles(); len(left) != 0 {
		t.Errorf("a transfer that failed verification left %v", left)
	}
	if r.run() != 0 || len(r.content(blob)) != 0 {
		t.Error("content attributed to the wrong hash")
	}
	// Same size, other bytes: the hash catches it.
	r2 := newRemoteEnv(t, remoteConfig)
	blob2, h2 := r2.remoteFile("D", "a.txt", "abcdefgh")
	r2.client.mu.Lock()
	r2.client.files[h2] = []byte("ABCDEFGH")
	r2.client.mu.Unlock()
	if err := r2.drain(r2.session()); err != nil {
		t.Fatal(err)
	}
	if row := r2.row(blob2); row.Status != db.QueuePending || !strings.Contains(row.LastError, "hash") || len(r2.stagedFiles()) != 0 {
		t.Errorf("same-size change: %+v %v", row, r2.stagedFiles())
	}
}

func TestClientErrorsAreHandledPerCode(t *testing.T) {
	r := newRemoteEnv(t, remoteConfig)
	gone, hg := r.remoteFile("D", "gone.txt", "gone\n")
	big, hb := r.remoteFile("D", "big.txt", "big\n")
	busy, hy := r.remoteFile("D", "busy.txt", "busy\n")
	r.client.behavior[hg], r.client.behavior[hb], r.client.behavior[hy] = "notfound", "toolarge", "busy"
	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	if row := r.row(gone); row.Status != db.QueuePending || row.Attempts != 1 || !strings.Contains(row.LastError, "gone") {
		t.Errorf("not found: %+v", row)
	}
	if row := r.row(big); row.Status != db.QueueSkipped || row.Reason != "too_large" {
		t.Errorf("too large: %+v", row)
	}
	// BUSY is not the blob's fault: no attempt counted, and the session slows down.
	if row := r.row(busy); row.Status != db.QueuePending || row.Attempts != 0 {
		t.Errorf("busy: %+v", row)
	}
	if len(r.stagedFiles()) != 0 {
		t.Errorf("leftovers: %v", r.stagedFiles())
	}
}

// A client that refuses a chunked pull before opening the file (it is gone, changed, too large, busy) must not take the
// server down: the transfer has a partial copy and no upload yet (the bug was a nil upload in clientError).
func TestClientErrorsBeforeAChunkedTransferOpensAreHandledPerCode(t *testing.T) {
	r := newRemoteEnv(t, remoteConfig)
	gone, hg := r.remoteFile("D", "gone.txt", "gone\n")
	big, hb := r.remoteFile("D", "big.txt", "big\n")
	busy, hy := r.remoteFile("D", "busy.txt", "busy\n")
	r.client.behavior[hg], r.client.behavior[hb], r.client.behavior[hy] = "notfound", "toolarge", "busy"
	sess := r.session()
	sess.Chunked = true
	if err := r.drain(sess); err != nil {
		t.Fatal(err)
	}
	if row := r.row(gone); row.Status != db.QueuePending || row.Attempts != 1 || !strings.Contains(row.LastError, "gone") {
		t.Errorf("not found: %+v", row)
	}
	if row := r.row(big); row.Status != db.QueueSkipped || row.Reason != "too_large" {
		t.Errorf("too large: %+v", row)
	}
	if row := r.row(busy); row.Status != db.QueuePending || row.Attempts != 0 {
		t.Errorf("busy: %+v", row)
	}
	if len(r.stagedFiles()) != 0 {
		t.Errorf("leftovers: %v", r.stagedFiles())
	}
}

func TestClientDisappearingMidTransferLeavesNothingBehind(t *testing.T) {
	r := newRemoteEnv(t, remoteConfig)
	blob, hash := r.remoteFile("D", "a.txt", strings.Repeat("0123456789", 10))
	r.client.behavior[hash] = "drop"
	err := r.drain(r.session())
	if err == nil {
		t.Error("the session reported no error")
	}
	if row := r.row(blob); row.Status != db.QueueAwaitingSource || row.Attempts != 0 {
		t.Errorf("row: %+v", row)
	}
	if left := r.stagedFiles(); len(left) != 0 || r.staging.Used() != 0 {
		t.Errorf("staging after a dropped connection: %v (%d bytes)", left, r.staging.Used())
	}
	// The next session of a client holding the blob wakes it up.
	r.svc.Puller().SessionStarted(context.Background(), r.session())
	if row := r.row(blob); row.Status != db.QueuePending {
		t.Errorf("after the next connection: %+v", row)
	}
	// A client that does not serve this source does not wake it.
	if _, err := r.d.Pool.Exec(context.Background(), `UPDATE index_queue SET status = 'awaiting_source'`); err != nil {
		t.Fatal(err)
	}
	r.svc.Puller().SessionStarted(context.Background(), Session{Sources: map[string]int{"other": r.source}, MaxConcurrent: 2})
	if row := r.row(blob); row.Status != db.QueueAwaitingSource {
		t.Errorf("woken by an unrelated client: %+v", row)
	}
}

func TestSessionBudget(t *testing.T) {
	cfg := remoteConfig + "\n"
	cfg = strings.Replace(cfg, "[pull]\nconcurrency = 2", "[pull]\nconcurrency = 2\nmax_transfers = 2", 1)
	r := newRemoteEnv(t, cfg)
	var blobs []int
	for _, n := range []string{"a", "b", "c", "d", "e"} {
		b, _ := r.remoteFile("D", n+".txt", "file "+n+"\n")
		blobs = append(blobs, b)
	}
	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	if got := len(r.client.requested()); got != 2 {
		t.Errorf("%d transfers, budget is 2", got)
	}
	if !r.client.wasStopped() {
		t.Error("no Stop")
	}
	staged, pending := 0, 0
	for _, b := range blobs {
		switch r.row(b).Status {
		case db.QueueStaged:
			staged++
		case db.QueuePending:
			pending++
		}
	}
	if staged != 2 || pending != 3 {
		t.Errorf("staged %d pending %d", staged, pending)
	}

	// Bytes: the first blob is always taken; the next ones must fit.
	cfg = strings.Replace(remoteConfig, "[pull]\nconcurrency = 2", "[pull]\nconcurrency = 1\nmax_bytes = \"30B\"", 1)
	r2 := newRemoteEnv(t, cfg)
	for _, n := range []string{"a", "b", "c"} {
		r2.remoteFile("D", n+".txt", strings.Repeat(n, 14)+"\n") // 15 bytes each
	}
	if err := r2.drain(r2.session()); err != nil {
		t.Fatal(err)
	}
	if got := len(r2.client.requested()); got != 2 {
		t.Errorf("byte budget of 30B allowed %d transfers of 15B", got)
	}
}

func TestTimeBudgetCancelsTransfersInFlight(t *testing.T) {
	cfg := strings.Replace(remoteConfig, "[pull]\nconcurrency = 2", "[pull]\nconcurrency = 2\nmax_duration = \"700ms\"", 1)
	cfg = strings.Replace(cfg, `stall_timeout = "400ms"`, `stall_timeout = "30s"`, 1)
	r := newRemoteEnv(t, cfg)
	done, hd := r.remoteFile("D", "done.txt", "quick\n")
	slow, hs := r.remoteFile("D", "slow.txt", "this one never completes\n")
	_, _ = done, hd
	r.client.behavior[hs] = "stall"
	start := time.Now()
	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 10*time.Second {
		t.Errorf("session lasted %s", time.Since(start))
	}
	r.client.mu.Lock()
	cancels := len(r.client.cancels)
	r.client.mu.Unlock()
	if cancels != 1 || !r.client.wasStopped() {
		t.Errorf("cancels %d stopped %v", cancels, r.client.wasStopped())
	}
	// The cancelled transfer is released untouched, the finished one is staged.
	if row := r.row(slow); row.Status != db.QueuePending || row.Attempts != 0 {
		t.Errorf("cancelled row: %+v", row)
	}
	if row := r.row(done); row.Status != db.QueueStaged {
		t.Errorf("finished row: %+v", row)
	}
	if left := r.stagedFiles(); len(left) != 1 {
		t.Errorf("staging: %v", left)
	}
}

func TestStalledTransferIsCancelledAndRetried(t *testing.T) {
	r := newRemoteEnv(t, remoteConfig) // stall_timeout 400ms
	blob, hash := r.remoteFile("D", "a.txt", "never arrives\n")
	r.client.behavior[hash] = "stall"
	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	r.client.mu.Lock()
	cancels := len(r.client.cancels)
	r.client.mu.Unlock()
	if cancels != 1 {
		t.Errorf("%d cancellations", cancels)
	}
	if row := r.row(blob); row.Status != db.QueuePending || row.Attempts != 1 || !strings.Contains(row.LastError, "no data") {
		t.Errorf("row: %+v", row)
	}
	if len(r.stagedFiles()) != 0 {
		t.Errorf("leftovers: %v", r.stagedFiles())
	}
}

func TestOnlyWhatTheServerWantsFromTheSessionsSourcesIsPulled(t *testing.T) {
	r := newRemoteEnv(t, strings.Replace(remoteConfig, "skip_projects = false", "skip_projects = false\nskip_paths = [\"nas:Photos\"]", 1))
	wanted, _ := r.remoteFile("Documents", "a.txt", "wanted\n")
	_, _ = r.remoteFile("Photos", "b.txt", "managed by immich\n")
	otherNas, err := r.d.CreateSource(context.Background(), r.user, "nas2", db.StrategyRemote, nil)
	if err != nil {
		t.Fatal(err)
	}
	elsewhere := r.record(otherNas, "D", "c.txt", sum([]byte("not served by this client")), "text/plain", 25, 1)
	// A blob that also lives in a local source is read from disk, not pulled.
	localCopy := r.index(r.write("Local/d.txt", "present locally\n"))
	r.client.mu.Lock()
	r.client.files[r.hashOf(localCopy)] = []byte("present locally\n")
	r.client.mu.Unlock()
	r.record(r.nas, "D", "d-copy.txt", r.hashOf(localCopy), "text/plain; charset=utf-8", 16, 1)

	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	reqs := r.client.requested()
	if len(reqs) != 1 || reqs[0].GetPathHint() != "Documents/a.txt" {
		t.Errorf("requests: %v", reqs)
	}
	if row := r.row(wanted); row.Status != db.QueueStaged {
		t.Errorf("wanted: %+v", row)
	}
	if row := r.row(elsewhere); row.Status != db.QueuePending {
		t.Errorf("other source: %+v", row)
	}
	if row := r.row(localCopy); row.Status != db.QueuePending {
		t.Errorf("local copy: %+v", row)
	}
}

func TestFullStagingAreaHoldsTheSessionBack(t *testing.T) {
	cfg := strings.Replace(remoteConfig, "[pull]\nconcurrency = 2", "[pull]\nconcurrency = 1\nmax_duration = \"1500ms\"", 1)
	r := newRemoteEnv(t, cfg)
	// The staging area fits one 20-byte blob.
	_ = r.staging.Close()
	small, err := stagingWithCap(r.stageDir, 25)
	if err != nil {
		t.Fatal(err)
	}
	r.staging = small
	r.svc.opts.Staging = small
	a, _ := r.remoteFile("D", "a.txt", strings.Repeat("a", 19)+"\n")
	b, _ := r.remoteFile("D", "b.txt", strings.Repeat("b", 19)+"\n")
	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	if got := len(r.client.requested()); got != 1 {
		t.Errorf("%d transfers into a staging area that fits one", got)
	}
	// The one that did not fit is untouched, not failed.
	rows := []queueRow{r.row(a), r.row(b)}
	if rows[0].Status != db.QueueStaged || rows[1].Status != db.QueuePending || rows[1].Attempts != 0 {
		t.Errorf("rows: %+v", rows)
	}
}

func TestBlobLargerThanTheStagingAreaIsSkippedNotAwaited(t *testing.T) {
	r := newRemoteEnv(t, remoteConfig)
	_ = r.staging.Close()
	small, err := stagingWithCap(r.stageDir, 25)
	if err != nil {
		t.Fatal(err)
	}
	r.staging = small
	r.svc.opts.Staging = small
	huge, _ := r.remoteFile("D", "huge.txt", strings.Repeat("h", 100)+"\n")
	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	if row := r.row(huge); row.Status != db.QueueSkipped || row.Reason != "too_large" || len(r.client.requested()) != 0 {
		t.Errorf("row: %+v, requests %d", row, len(r.client.requested()))
	}
}

// A server killed mid-transfer, or between a pull and its processing, leaves no
// staging file and no row stuck behind a lease: the restart empties the area,
// puts the rows back to pending, and the blobs are pulled again.
func TestRestartAfterACrashLeavesNothingBehind(t *testing.T) {
	ctx := context.Background()
	r := newRemoteEnv(t, remoteConfig)
	staged, hs := r.remoteFile("D", "staged.txt", "pulled and verified, waiting for a worker\n")
	mid, hm := r.remoteFile("D", "mid.txt", "a transfer that was in progress when the server died\n")
	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	_ = hm
	// The crash: one blob is staged, another was being pulled (a .part file and a
	// staging row), a third was processing under a lease.
	proc := r.index(r.write("Local/p.txt", "was being processed\n"))
	if _, err := r.d.Pool.Exec(ctx, `UPDATE index_queue SET status = 'staging', locked_by = 'dead-1', locked_at = now() WHERE blob_id = $1`, mid); err != nil {
		t.Fatal(err)
	}
	if _, err := r.d.Pool.Exec(ctx, `UPDATE index_queue SET status = 'processing', locked_by = 'dead-1', locked_at = now() WHERE blob_id = $1`, proc); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(r.staging.Dir()+"/pull-9.part", []byte("half"), 0o600); err != nil {
		t.Fatal(err)
	}
	if len(r.stagedFiles()) < 2 {
		t.Fatalf("setup: %v", r.stagedFiles())
	}

	// Restart: the staging directory is emptied when it is opened, then the queue reset.
	_ = r.staging.Close()
	reopened, err := stagingWithCap(r.stageDir, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	r.staging = reopened
	if left := r.stagedFiles(); len(left) != 0 || reopened.Used() != 0 {
		t.Errorf("staging after a restart: %v", left)
	}
	if n, err := r.d.ResetInFlight(ctx, 3); err != nil || n != 3 {
		t.Fatalf("reset: %d %v", n, err)
	}
	for blob, attempts := range map[int]int{staged: 0, mid: 0, proc: 1} {
		if row := r.row(blob); row.Status != db.QueuePending || row.Attempts != attempts {
			t.Errorf("blob %d: %+v", blob, row)
		}
	}
	// Nothing is locked: a new session (a new stream) pulls them again.
	r.svc.opts.Staging = reopened
	old := r.client
	r.client = newFakeClient(t)
	r.client.files = old.files
	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	if row := r.row(staged); row.Status != db.QueueStaged {
		t.Errorf("after the restart: %+v", row)
	}
	_ = hs
}

// The stall clock measures the client's silence, not the server's own backlog: when handling one
// transfer is slow (a loaded database), the chunks of the others wait in the receive queue, and a
// tick arriving at that moment must not cancel a transfer whose data is already here.
func TestSlowServerHandlingIsNotTakenForAStalledClient(t *testing.T) {
	cfg := strings.Replace(remoteConfig, `stall_timeout = "400ms"`, `stall_timeout = "150ms"`, 1)
	r := newRemoteEnv(t, cfg)
	a, _ := r.remoteFile("D", "a.txt", "first file\n")
	b, _ := r.remoteFile("D", "b.txt", "second file, a little longer\n")
	// Recording a staged blob takes 600 ms, four times the stall timeout.
	for _, q := range []string{
		`CREATE FUNCTION slow_stage() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.6); RETURN NEW; END $$`,
		`CREATE TRIGGER slow_stage BEFORE UPDATE ON index_queue FOR EACH ROW WHEN (NEW.status = 'staged' AND OLD.status IS DISTINCT FROM 'staged') EXECUTE FUNCTION slow_stage()`,
	} {
		if _, err := r.d.Pool.Exec(context.Background(), q); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.drain(r.session()); err != nil {
		t.Fatal(err)
	}
	r.client.mu.Lock()
	cancels := len(r.client.cancels)
	r.client.mu.Unlock()
	if cancels != 0 {
		t.Errorf("%d transfer(s) cancelled as stalled although the client had sent everything", cancels)
	}
	for _, blob := range []int{a, b} {
		if row := r.row(blob); row.Status != db.QueueStaged {
			t.Errorf("blob %d: %+v", blob, row)
		}
	}
}

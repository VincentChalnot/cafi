package download

import (
	"context"
	"errors"
	"testing"
	"time"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func presenceHandshake(codes ...string) *cafiv1.ClientMessage {
	return &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Handshake{Handshake: &cafiv1.Handshake{
		SourceCode: codes[0], SourceCodes: codes, Capabilities: []string{PresenceCapability}}}}
}

func heartbeat() *cafiv1.ClientMessage {
	return &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Heartbeat{Heartbeat: &cafiv1.Heartbeat{}}}
}

// waitOnline polls the relay until Online(source) is want.
func waitOnline(t *testing.T, r *Relay, source int, want bool) {
	t.Helper()
	for range 500 {
		if r.Online(source) == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("source %d: Online never became %v", source, want)
}

func presenceCount(r *Relay, source int) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.presences[source]
}

// attachPresence attaches a presence client and waits until the relay has counted it (the source may be online already).
func attachPresence(t *testing.T, r *Relay, granted map[string]int, c *fakeClient, hs *cafiv1.ClientMessage, source int) <-chan error {
	t.Helper()
	before := presenceCount(r, source)
	done := make(chan error, 1)
	c.say(hs)
	go func() { done <- r.Attach(c.ctx, c, granted) }()
	for range 500 {
		if presenceCount(r, source) > before {
			return done
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("source %d: the presence was never counted", source)
	return nil
}

func ended(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Attach never returned")
	}
	return nil
}

func TestPresenceMakesASourceOnlineAndNothingElse(t *testing.T) {
	r := testRelay()
	c := newFakeClient()
	defer c.cancel()
	done := attachPresence(t, r, map[string]int{"home": 1, "other": 2}, c, presenceHandshake("home"), 1)

	if r.Online(2) || r.Online(3) {
		t.Error("a source the handshake did not name is online")
	}
	// Presence is not the ability to serve: no file is available, none can be opened, and no request is ever sent.
	if ok, err := r.Available(t.Context(), Target{SourceID: 1}); ok || err != nil {
		t.Errorf("Available on a presence-only source: %v %v", ok, err)
	}
	rc, err := r.Open(t.Context(), target("hello"))
	if !errors.Is(err, ErrOffline) || rc != nil {
		t.Errorf("Open on a presence-only source: %v %v", rc, err)
	}
	select {
	case m := <-c.toCli:
		if m.GetHeartbeat() == nil {
			t.Errorf("the relay sent %v to a presence client", m)
		}
	case <-time.After(300 * time.Millisecond):
	}

	c.say(heartbeat())
	c.cancel() // the connection is lost
	_ = ended(t, done)
	waitOnline(t, r, 1, false)
}

func TestPresenceIsAcceptedOnlyAloneAndForGrantedSources(t *testing.T) {
	granted := map[string]int{"home": 1}
	bad := map[string]*cafiv1.Handshake{
		"with the download capability": {SourceCode: "home", SourceCodes: []string{"home"}, Capabilities: []string{PresenceCapability, Capability}, MaxConcurrentPulls: 0},
		"with a pull slot":             {SourceCode: "home", SourceCodes: []string{"home"}, Capabilities: []string{PresenceCapability}, MaxConcurrentPulls: 1},
		"with a size limit":            {SourceCode: "home", SourceCodes: []string{"home"}, Capabilities: []string{PresenceCapability}, MaxBlobSize: 10},
		"with a slot and downloads":    {SourceCode: "home", SourceCodes: []string{"home"}, Capabilities: []string{Capability, PresenceCapability}, MaxConcurrentPulls: 2},
	}
	for name, hs := range bad {
		r := testRelay()
		c := newFakeClient()
		c.say(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Handshake{Handshake: hs}})
		err := r.Attach(c.ctx, c, granted)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: %v", name, err)
		}
		if r.Online(1) {
			t.Errorf("%s: the source went online", name)
		}
		if ok, _ := r.Available(t.Context(), Target{SourceID: 1}); ok {
			t.Errorf("%s: the source became downloadable", name)
		}
		c.cancel()
	}

	// A source the token may not use is not accepted, whatever the handshake says.
	r := testRelay()
	c := newFakeClient()
	defer c.cancel()
	c.say(presenceHandshake("elsewhere"))
	if err := r.Attach(c.ctx, c, granted); status.Code(err) != codes.PermissionDenied {
		t.Errorf("an unauthorized source: %v", err)
	}
	// Only the granted sources of a mixed handshake go online.
	c2 := newFakeClient()
	defer c2.cancel()
	done := attachPresence(t, r, granted, c2, presenceHandshake("home", "elsewhere"), 1)
	if r.Online(2) {
		t.Error("an ungranted source went online")
	}
	c2.cancel()
	_ = ended(t, done)
}

func TestPresenceCarriesHeartbeatsOnly(t *testing.T) {
	r := testRelay()
	c := newFakeClient()
	defer c.cancel()
	done := attachPresence(t, r, map[string]int{"home": 1}, c, presenceHandshake("home"), 1)
	// A presence client that answers like a holder is dropped.
	c.say(chunk("r1", 0, "bytes"))
	if err := ended(t, done); status.Code(err) != codes.InvalidArgument {
		t.Errorf("a presence attachment sending content: %v", err)
	}
	waitOnline(t, r, 1, false)
}

func TestPresenceNeitherEvictsNorIsEvictedByAHolder(t *testing.T) {
	r := testRelay()
	granted := map[string]int{"home": 1}
	holder := newFakeClient()
	defer holder.cancel()
	holderDone := attach(t, r, granted, holder, handshake("home"), 1)

	p := newFakeClient()
	defer p.cancel()
	presenceDone := attachPresence(t, r, granted, p, presenceHandshake("home"), 1)

	// The holder is still the holder: still downloadable, never told to stop.
	if ok, _ := r.Available(t.Context(), Target{SourceID: 1}); !ok {
		t.Fatal("the presence took the source from its holder")
	}
	select {
	case err := <-holderDone:
		t.Fatalf("the holder was ended: %v", err)
	default:
	}
	// And a request still goes to the holder, never to the presence.
	content := "still served"
	ch := open(r, t.Context(), target(content))
	req := holder.next(t).GetPullRequest()
	if req == nil {
		t.Fatal("the holder got no request")
	}
	holder.say(chunk(req.GetRequestId(), 0, content))
	holder.say(end(req.GetRequestId(), len(content), sum(content)))
	if o := wait(t, ch); o.err != nil {
		t.Fatalf("download through the holder: %v", o.err)
	} else {
		_ = o.rc.Close()
	}
	for len(p.toCli) > 0 {
		if m := <-p.toCli; m.GetHeartbeat() == nil {
			t.Fatalf("the presence client was sent %v", m)
		}
	}

	// A holder arriving later does not end the presence either.
	holder2 := newFakeClient()
	defer holder2.cancel()
	holder.cancel()
	_ = ended(t, holderDone)
	if !r.Online(1) {
		t.Fatal("with the holder gone the presence should keep the source online")
	}
	if ok, _ := r.Available(t.Context(), Target{SourceID: 1}); ok {
		t.Fatal("a presence alone made originals available")
	}
	attach(t, r, granted, holder2, handshake("home"), 1)
	select {
	case err := <-presenceDone:
		t.Fatalf("a holder ended the presence: %v", err)
	default:
	}
	if !r.Online(1) {
		t.Fatal("source offline with a holder and a presence")
	}
	p.cancel()
	_ = ended(t, presenceDone)
	if !r.Online(1) {
		t.Fatal("the end of a presence took the holder's source offline")
	}
}

func TestTwoPresencesOfASourceAreCountedNotReplaced(t *testing.T) {
	r := testRelay()
	granted := map[string]int{"home": 1}
	first := newFakeClient()
	defer first.cancel()
	firstDone := attachPresence(t, r, granted, first, presenceHandshake("home"), 1)
	second := newFakeClient()
	defer second.cancel()
	secondDone := attachPresence(t, r, granted, second, presenceHandshake("home"), 1)
	select {
	case err := <-firstDone:
		t.Fatalf("a second presence ended the first: %v", err)
	default:
	}
	// The source stays online until the last of them goes, however they end.
	first.cancel()
	_ = ended(t, firstDone)
	if !r.Online(1) {
		t.Fatal("the end of one presence took the source offline while another is attached")
	}
	second.cancel()
	_ = ended(t, secondDone)
	waitOnline(t, r, 1, false)
	if len(r.presences) != 0 {
		t.Fatalf("presence counts left behind: %v", r.presences)
	}
}

func TestSilentPresenceIsDroppedAndCanReattach(t *testing.T) {
	r := NewRelay(Options{Heartbeat: 10 * time.Millisecond, Silence: 150 * time.Millisecond})
	granted := map[string]int{"home": 1}
	c := newFakeClient()
	defer c.cancel()
	done := attachPresence(t, r, granted, c, presenceHandshake("home"), 1)
	if err := ended(t, done); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("a silent presence: %v", err)
	}
	waitOnline(t, r, 1, false)

	// A client that keeps sending heartbeats stays; and one can attach again after a loss.
	again := newFakeClient()
	defer again.cancel()
	done = attachPresence(t, r, granted, again, presenceHandshake("home"), 1)
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				again.say(heartbeat())
			}
		}
	}()
	time.Sleep(400 * time.Millisecond) // well past the silence limit
	close(stop)
	if !r.Online(1) {
		t.Fatal("a presence sending heartbeats was dropped")
	}
	again.cancel()
	_ = ended(t, done)
}

func TestOnlineThroughLocalIsTheFallbacksAndLooksNothingUp(t *testing.T) {
	r := testRelay()
	c := newFakeClient()
	defer c.cancel()
	done := attachPresence(t, r, map[string]int{"home": 1}, c, presenceHandshake("home"), 1)
	defer func() { c.cancel(); _ = ended(t, done) }()

	resolved := 0
	resolve := func(_ context.Context, id int) (string, bool, error) {
		resolved++
		if id == 5 {
			return "/srv/local", true, nil
		}
		return "", false, nil
	}
	l := NewLocal(resolve, nil, r, 0, 0)
	// Online counts attached clients only: a source the server reads itself has none, and is not looked up (no query per source).
	for id, want := range map[int]bool{1: true, 2: false, 5: false} {
		if got := l.Online(id); got != want {
			t.Errorf("Local.Online(%d) = %v, want %v", id, got, want)
		}
	}
	if resolved != 0 {
		t.Errorf("Online resolved %d sources", resolved)
	}
	// Presence through Local is still no ability to open a remote original.
	if ok, _ := l.Available(t.Context(), Target{SourceID: 1}); ok {
		t.Error("a presence made an original available through Local")
	}
	if _, err := l.Open(t.Context(), target("x")); !errors.Is(err, ErrOffline) {
		t.Errorf("Open through Local: %v", err)
	}
	if got := NewLocal(resolve, nil, nil, 0, 0).Online(1); got {
		t.Error("a Local without fallback reported a remote source online")
	}
}

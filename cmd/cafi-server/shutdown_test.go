package main

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// Serve returning after a stop must not let the command exit while a held job
// has not settled its lease.
func TestServeAndJoinWaitsForTheShutdown(t *testing.T) {
	var settled atomic.Bool
	done := make(chan struct{})
	go func() {
		time.Sleep(100 * time.Millisecond) // the held job finishing
		settled.Store(true)
		close(done)
	}()
	if err := serveAndJoin(func() error { return nil }, done, func() { t.Error("aborted") }); err != nil {
		t.Fatal(err)
	}
	if !settled.Load() {
		t.Fatal("the command returned before the shutdown sequence was over")
	}
}

func TestServeAndJoinAbortsOnAServeFailure(t *testing.T) {
	boom := errors.New("listener died")
	aborted := false
	err := serveAndJoin(func() error { return boom }, make(chan struct{}), func() { aborted = true })
	if !errors.Is(err, boom) || !aborted {
		t.Fatalf("%v %v", err, aborted)
	}
}

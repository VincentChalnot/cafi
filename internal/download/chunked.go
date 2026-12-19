package download

import (
	"context"
	"fmt"
	"io"
	"math/bits"
	"strconv"
	"sync"
	"time"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/staging"
	"github.com/VincentChalnot/cafi/internal/transfer"
)

// groupLog2 is the exponent of a group size in KiB, or an error when the size
// cannot be a group (a power of two from 2 KiB to 2 MiB).
func groupLog2(group int64) (int, error) {
	if group < 2048 || group > 2<<20 || group&(group-1) != 0 {
		return 0, fmt.Errorf("download: a verification group is a power of two between 2 KiB and 2 MiB, not %d", group)
	}
	return bits.Len64(uint64(group/1024)) - 1, nil
}

// windowReader returns the Reader of a verified file: its window is a private
// file of store, as small as the file allows, counted in the quota while the
// Reader is open and given back by Close. A full quota is ErrBusy.
func windowReader(ctx context.Context, store staging.Store, spec transfer.Spec, o transfer.Origin, window int, onClose func()) (*transfer.Reader, error) {
	w := int(max(1, min(int64(window), spec.Groups())))
	win, err := store.Window(min(int64(w)*spec.GroupSize(), spec.Size))
	if err != nil {
		return nil, ErrBusy
	}
	return transfer.NewReader(ctx, spec, o, win, transfer.ReaderOptions{
		Policy:  transfer.Policy{Window: w},
		Check:   checkOf(ctx),
		OnClose: onClose,
	}), nil
}

// openChunked asks the holder to open the file in groups, waits until it has
// built the BLAKE3 tree of the file and found its root to be the indexed hash,
// and returns a Reader that fetches, verifies and releases groups as they are
// read. Nothing but a verified byte leaves it.
func (s *session) openChunked(ctx context.Context, t Target) (io.ReadSeekCloser, error) {
	r := s.relay
	log2, err := groupLog2(r.opts.Group)
	if err != nil {
		return nil, err
	}
	spec, err := transfer.NewSpec(t.Blake3, t.Size, log2)
	if err != nil {
		return nil, ErrChanged
	}

	id := "dl-" + strconv.FormatUint(r.seq.Add(1), 10)
	remote := transfer.NewRemote(func(seq uint64, off, n int64) error {
		return s.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_ReadRange{ReadRange: &cafiv1.ReadRange{
			RequestId: id, Seq: seq, Offset: uint64(off), Length: uint64(n),
		}}})
	}, r.opts.Stall)
	opened := make(chan *cafiv1.BlobOpened, 1)
	failed := make(chan error, 1)
	// The transfer is complete before the session can route anything to it.
	tr := &pending{done: make(chan struct{}), onMsg: func(m *cafiv1.ClientMessage) {
		switch x := m.GetMessage().(type) {
		case *cafiv1.ClientMessage_BlobOpened:
			select {
			case opened <- x.BlobOpened:
			default:
			}
		case *cafiv1.ClientMessage_BlobSlice:
			remote.Deliver(x.BlobSlice.GetSeq(), x.BlobSlice.GetData())
		case *cafiv1.ClientMessage_BlobProgress:
			remote.Touch()
		case *cafiv1.ClientMessage_BlobError:
			err := transfer.FromClient(x.BlobError)
			remote.Fail(err)
			select {
			case failed <- err:
			default:
			}
		}
	}}
	s.mu.Lock()
	if len(s.active) >= s.max {
		s.mu.Unlock()
		return nil, ErrBusy
	}
	s.active[id] = tr
	s.mu.Unlock()
	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			s.mu.Lock()
			delete(s.active, id)
			s.mu.Unlock()
			close(tr.done)
		})
	}
	ok := false
	defer func() {
		if !ok {
			cleanup()
		}
	}()
	go func() {
		select {
		case <-s.gone:
			remote.Fail(ErrOffline)
		case <-tr.done:
		}
	}()
	closeRemote := func() {
		// Best effort: the client forgets the transfer and its descriptor.
		_ = s.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_CloseTransfer{CloseTransfer: &cafiv1.CloseTransfer{RequestId: id}}})
	}

	rd, err := windowReader(ctx, r.opts.Store, spec, remote, r.opts.Window, func() {
		remote.Fail(context.Canceled)
		closeRemote()
		cleanup()
	})
	if err != nil {
		return nil, err
	}
	fail := func(cause error) (io.ReadSeekCloser, error) {
		_ = rd.Close() // closes the transfer on the client and frees the window
		return nil, cause
	}
	if err := s.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_PullRequest{PullRequest: &cafiv1.PullRequest{
		RequestId: id, Blake3: t.Blake3, SourceCode: s.sources[t.SourceID], PathHint: t.Path,
		Size: uint64(t.Size), Download: true, Chunked: true, GroupLog2: uint32(log2),
	}}}); err != nil {
		return fail(ErrOffline)
	}
	deadline := time.NewTimer(r.opts.Timeout)
	defer deadline.Stop()
	stall := time.NewTimer(r.opts.Stall)
	defer stall.Stop()
	for {
		select {
		case <-ctx.Done():
			return fail(context.Cause(ctx))
		case <-deadline.C:
			return fail(ErrTimeout)
		case <-s.gone:
			return fail(ErrOffline)
		case err := <-failed:
			return fail(err)
		case <-stall.C:
			// The client reports progress while it reads the file: silence is stalling.
			if idle := remote.Idle(); idle < r.opts.Stall {
				stall.Reset(r.opts.Stall - idle)
				continue
			}
			return fail(ErrTimeout)
		case o := <-opened:
			if int64(o.GetSize()) != t.Size || int(o.GetGroupLog2()) != log2 {
				return fail(ErrChanged)
			}
			ok = true
			return rd, nil
		}
	}
}

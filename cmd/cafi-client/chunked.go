package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"time"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/transfer"
)

// A chunked transfer (PullRequest.chunked): the client builds the BLAKE3 tree
// of the file in one pass, tells the server it is open, then serves the
// groups the server asks for as Bao slices. It never sends anything unasked, so
// the server alone decides how much is in flight, and every slice can be
// checked by the server against the BLAKE3 it knows.

var (
	// chunkIdle ends a transfer the server stopped asking anything of.
	chunkIdle = 5 * time.Minute
	// chunkFault lets tests damage or hold back a slice before it is sent: it returns
	// the bytes to send, or false to send nothing.
	chunkFault func(request string, offset int64, slice []byte) ([]byte, bool)
)

// treeCacheBytes bounds the trees kept so that a resumed transfer or a Range
// request does not read the whole file again.
const treeCacheBytes = 64 << 20

type chunkSession struct {
	ranges chan *cafiv1.ReadRange
}

// readRange hands a ReadRange to its transfer. A transfer that is gone ignores it.
func (p *pullServer) readRange(r *cafiv1.ReadRange) {
	p.mu.Lock()
	cs := p.chunks[r.GetRequestId()]
	p.mu.Unlock()
	if cs == nil {
		return
	}
	select {
	case cs.ranges <- r:
	default: // the server asks for more than its window: it asks again on its stall
	}
}

func (p *pullServer) serveChunked(ctx context.Context, req *cafiv1.PullRequest, f *os.File, info fs.FileInfo) {
	id := req.GetRequestId()
	log2 := int(req.GetGroupLog2())
	if log2 == 0 {
		log2 = transfer.DefaultLog2
	}
	log2 = min(log2, transfer.MaxLog2)
	key := transfer.FileKey(info, log2)
	tree, hit := p.trees.Get(key)
	if !hit {
		last := time.Now()
		var err error
		tree, err = transfer.BuildTree(ctx, f, info.Size(), log2, func(read int64) {
			if time.Since(last) < time.Second {
				return
			}
			last = time.Now()
			_ = p.send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobProgress{BlobProgress: &cafiv1.BlobProgress{
				RequestId: id, BytesRead: uint64(read),
			}}})
		})
		switch {
		case ctx.Err() != nil:
			return
		case errors.Is(err, transfer.ErrChanged):
			p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_CHANGED, "the file is shorter than the index says")
			return
		case errors.Is(err, transfer.ErrTooLarge):
			p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_TOO_LARGE, "the file is too large to be verified in groups")
			return
		case err != nil:
			p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_IO, "%v", err)
			return
		}
		p.trees.Put(key, tree)
	}
	if want := req.GetBlake3(); want != "" && tree.Hex() != want {
		p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_CHANGED, "the content no longer matches its hash")
		return
	}
	cs := &chunkSession{ranges: make(chan *cafiv1.ReadRange, 64)}
	p.mu.Lock()
	p.chunks[id] = cs
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.chunks, id)
		p.mu.Unlock()
	}()
	if err := p.send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobOpened{BlobOpened: &cafiv1.BlobOpened{
		RequestId: id, Size: uint64(tree.Size), GroupLog2: uint32(log2),
	}}}); err != nil {
		log.Printf("Opening a chunked transfer: %v", err)
		return
	}

	scratch := make([]byte, tree.GroupSize()*2)
	var sent int64
	idle := time.NewTimer(chunkIdle)
	defer idle.Stop()
	for {
		select {
		case <-ctx.Done():
			return // the server cancelled or closed it: it needs no acknowledgement
		case <-idle.C:
			return
		case r := <-cs.ranges:
			idle.Reset(chunkIdle)
			off, n, err := tree.ValidRange(r.GetOffset(), r.GetLength())
			if err != nil {
				p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_IO, "invalid range requested")
				return
			}
			slice, err := tree.Slice(f, off, n)
			if err == nil {
				// The file moved under the tree: say so instead of sending what
				// the server would refuse.
				if int64(len(scratch)) < n {
					scratch = make([]byte, n)
				}
				if verr := transfer.VerifySlice(tree.Spec, off, n, slice, scratch); verr != nil {
					p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_CHANGED, "the file changed while it was being sent")
					return
				}
			} else if errors.Is(err, os.ErrNotExist) || errors.Is(err, io.ErrUnexpectedEOF) {
				p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_CHANGED, "the file changed while it was being sent")
				return
			} else {
				p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_IO, "%s", fmt.Sprintf("reading a group: %v", err))
				return
			}
			if chunkFault != nil {
				var ok bool
				if slice, ok = chunkFault(id, off, slice); !ok {
					continue
				}
			}
			if err := p.send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobSlice{BlobSlice: &cafiv1.BlobSlice{
				RequestId: id, Seq: r.GetSeq(), Offset: uint64(off), Data: slice,
			}}}); err != nil {
				log.Printf("Sending a slice: %v", err)
				return
			}
			sent += int64(len(slice))
			if p.verbose {
				log.Printf("Served %s:%s group at %d (%d bytes so far)", req.GetSourceCode(), req.GetPathHint(), off, sent)
			}
		}
	}
}

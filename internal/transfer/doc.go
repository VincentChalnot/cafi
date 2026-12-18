// Package transfer moves the bytes of a file between a holder (a client daemon
// over gRPC, or a local disk) and the server in verifiable, resumable pieces.
//
// The file is cut into groups of 2^k KiB (default 1 MiB, one subtree of the
// BLAKE3 tree) and the holder answers "read this group" requests with a Bao
// slice: the raw bytes of the group preceded by the tree nodes that link it to
// the root. The receiver knows only the BLAKE3 of the file (the root), so a
// slice is accepted if and only if it hashes up to that root; nothing the
// sender says is trusted, and bytes of two versions of a file can never be
// mixed because they cannot both verify against one root. The verification is
// lukechampine.com/blake3/bao (DecodeSlice).
//
// A transfer is driven by the receiver (Fill for whole files going to
// staging, Reader for a window of a file going to a browser) so that a
// corrupt group is refetched alone and, after a disconnection, only the
// groups that are missing are asked for again.
package transfer

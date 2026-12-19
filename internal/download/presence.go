package download

import (
	"context"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Presence tells whether a client is attached for a source right now. It is
// about the client, not about the originals: a source can be online and serve
// nothing (the client attached with PresenceCapability). Whether a given
// original can be downloaded is Service.Available, and nothing here feeds it.
// It looks at what is in memory and nothing else: no database, no network.
type Presence interface {
	Online(sourceID int) bool
}

// attachPresence serves a presence attachment: the handshake announces
// PresenceCapability alone with no pull slot (anything else is refused, so a
// client cannot be at once a presence and a holder), its sources are those of
// the handshake the token may use, and until the stream ends the relay counts
// it for them. Nothing the client says, other than heartbeats, is accepted, and
// nothing is ever sent to it but heartbeats.
func (r *Relay) attachPresence(ctx context.Context, stream AttachStream, hs *cafiv1.Handshake, granted map[string]int) error {
	if caps := hs.GetCapabilities(); len(caps) != 1 || caps[0] != PresenceCapability || hs.GetMaxConcurrentPulls() != 0 || hs.GetMaxBlobSize() != 0 {
		return status.Error(codes.InvalidArgument, "a presence attachment announces the presence capability alone, with no pull slot")
	}
	ids := map[int]bool{}
	for _, code := range append([]string{hs.GetSourceCode()}, hs.GetSourceCodes()...) {
		if id, ok := granted[code]; ok {
			ids[id] = true
		}
	}
	if len(ids) == 0 {
		return status.Error(codes.PermissionDenied, "no source of the handshake is accessible via this token")
	}
	r.mu.Lock()
	for id := range ids {
		r.presences[id]++
	}
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		for id := range ids {
			if r.presences[id]--; r.presences[id] <= 0 {
				delete(r.presences, id)
			}
		}
		r.mu.Unlock()
	}()
	// hold is the only one to send on this stream, and nobody replaces a presence: no lock, no stop channel.
	return r.hold(ctx, stream, stream.Send, nil, func(m *cafiv1.ClientMessage) error {
		if m.GetHeartbeat() == nil {
			return status.Error(codes.InvalidArgument, "a presence attachment carries heartbeats only")
		}
		return nil
	})
}

// Online says whether a client is attached right now for exactly this source,
// serving downloads or only present: a count in memory, nothing else. It says
// nothing about any file.
func (r *Relay) Online(sourceID int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sessions[sourceID] != nil || r.presences[sourceID] > 0
}

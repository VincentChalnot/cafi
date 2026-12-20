package httpapi

import (
	"context"
	"errors"
	"github.com/VincentChalnot/cafi/internal/authn"
	"net/http"
	"sort"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/download"
)

// rfc3339 renders a Unix-seconds mtime the way the API does (spec 02 §3).
func rfc3339(unix int64) string { return time.Unix(unix, 0).UTC().Format(time.RFC3339) }

func rfc3339Ptr(unix *int64) *string {
	if unix == nil {
		return nil
	}
	s := rfc3339(*unix)
	return &s
}

func timePtr(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := t.UTC().Format(time.RFC3339)
	return &s
}

func strategyName(s int) string {
	switch s {
	case 1:
		return "local"
	case 2:
		return "remote"
	default:
		return "none"
	}
}

// GET /api/v1/session
func (s *Server) session(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	user := map[string]any{"id": p.UserID, "username": p.Username, "display_name": p.DisplayName}
	if p.Email != "" {
		user["email"] = p.Email
	}
	auth := map[string]any{"via": p.Via, "methods": s.authMethods(r.Context())}
	if p.Session {
		auth["csrf_token"] = p.CSRF
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"user":              user,
		"scope":             p.Scope,
		"can_manage_spaces": p.Scope == ScopeAdmin && p.Access.Unrestricted(),
		"expires_at":        p.ExpiresAt.UTC().Format(time.RFC3339),
		"auth":              auth,
		"server": map[string]any{
			"version":      Version,
			"capabilities": s.capabilities(),
		},
	})
	return nil
}

// authMethods lists the ways to authenticate this server offers.
func (s *Server) authMethods(ctx context.Context) []string {
	m := []string{"web_token"}
	if s.cfg.Auth.Enabled() {
		m = append(m, "oidc")
	}
	return m
}

type sourceDTO struct {
	ID             int     `json:"id"`
	Code           string  `json:"code"`
	Strategy       string  `json:"strategy"`
	Path           *string `json:"path"`
	FileCount      int64   `json:"file_count"`
	TotalSize      int64   `json:"total_size"`
	LastSeenAt     *string `json:"last_seen_at"`
	Online         bool    `json:"online"`
	FoldersBuiltAt *string `json:"folders_built_at"`
	// FoldersStale is true while file_count, total_size and the folder
	// statistics do not yet reflect the latest sync.
	FoldersStale bool `json:"folders_stale"`
	// Owner is the user the source belongs to.
	Owner string `json:"owner"`
	// Roots are the folders the visible tree starts at when the caller sees only
	// part of the source; null when it sees all of it.
	Roots []string `json:"roots"`
	// Sync is what the sync sessions of the source are doing and did last.
	Sync syncDTO `json:"sync"`
}

// syncDTO is the state of the scans of a source: idle, or syncing while a client has a session open.
type syncDTO struct {
	State      string  `json:"state"`
	StartedAt  *string `json:"started_at"`
	FinishedAt *string `json:"finished_at"`
	// FilesReceived counts the events recorded since StartedAt; null when the caller sees only part of the source.
	FilesReceived *int64 `json:"files_received"`
	// Error is the class of the failure that ended a session, never a path or a message from the data.
	Error *string `json:"error"`
}

func toSyncDTO(st db.SyncState) syncDTO {
	state := "idle"
	if st.Active {
		state = "syncing"
	}
	return syncDTO{State: state, StartedAt: timePtr(st.StartedAt), FinishedAt: timePtr(st.FinishedAt), FilesReceived: st.FilesReceived, Error: st.Error}
}

// GET /api/v1/sources
func (s *Server) sources(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	list, err := s.cfg.DB.ListSourcesWithStats(r.Context(), p.Access)
	if err != nil {
		return internalErr(err)
	}
	out := make([]sourceDTO, 0, len(list))
	for _, src := range list {
		out = append(out, sourceDTO{
			ID: src.ID, Code: src.Code, Strategy: strategyName(src.Strategy), Path: src.Path,
			FileCount: src.FileCount, TotalSize: src.TotalSize,
			LastSeenAt: timePtr(src.LastSeenAt), Online: s.sourceOnline(src.ID),
			FoldersBuiltAt: timePtr(src.FoldersBuiltAt),
			FoldersStale:   src.FoldersStale(),
			Owner:          src.Owner, Roots: src.Roots, Sync: toSyncDTO(src.Sync),
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"sources": out})
	return nil
}

// sourceOnline says whether a client is attached right now for this source
// (serving downloads or only present). It is about the client only: whether an
// original can be downloaded is availability, answered per file.
func (s *Server) sourceOnline(sourceID int) bool {
	p, ok := s.cfg.Downloads.(download.Presence)
	return ok && p.Online(sourceID)
}

// GET /api/v1/stats
func (s *Server) stats(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	st, err := s.cfg.DB.GetIndexStats(r.Context(), p.Access)
	if err != nil {
		return internalErr(err)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"paths":       st.Paths,
		"blobs":       st.Blobs,
		"total_bytes": st.TotalBytes,
		"dedup_bytes": st.DedupBytes,
		"index_queue": st.QueueByStatus,
		"extraction": map[string]any{
			"blobs_with_content": st.BlobsWithContent,
			"blobs":              st.Blobs,
		},
		"folders_stale_sources": st.FoldersStaleCount,
	})
	return nil
}

type blobPathDTO struct {
	FileID   string `json:"file_id"`
	SourceID int    `json:"source_id,omitempty"`
	SpaceID  string `json:"space_id,omitempty"`
	Owner    string `json:"owner"`
	Access   string `json:"access"`
	Source   string `json:"source"`
	Folder   string `json:"folder"`
	Filename string `json:"filename"`
	Path     string `json:"path"`
	Mtime    string `json:"mtime"`
}

func joinPath(folder, filename string) string {
	if folder == "" {
		return filename
	}
	return folder + "/" + filename
}

func pathDTO(p db.BlobPath) blobPathDTO {
	return blobPathDTO{FileID: p.FileID, SourceID: p.SourceID, SpaceID: p.SpaceID, Owner: p.Owner, Access: p.Access, Source: p.Source, Folder: p.Folder, Filename: p.Filename, Path: joinPath(p.Folder, p.Filename), Mtime: rfc3339(p.Mtime)}
}

// GET /api/v1/blobs/{blake3}
func (s *Server) blob(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	hash := r.PathValue("blake3")
	b, err := s.cfg.DB.GetBlobDetail(r.Context(), p.Access, hash)
	switch {
	case errors.Is(err, db.ErrNotFound):
		return errf(http.StatusNotFound, CodeBlobNotFound, "no such blob").with("blake3", hash)
	case err != nil:
		return internalErr(err)
	}
	paths := make([]blobPathDTO, 0, len(b.Paths))
	for _, bp := range b.Paths {
		paths = append(paths, pathDTO(bp))
	}
	metadata := make([]map[string]string, 0, len(b.Metadata))
	for _, m := range b.Metadata {
		metadata = append(metadata, map[string]string{"code": m.Code, "value": m.Value, "processor": m.Processor})
	}
	blocks := make([]map[string]any, 0, len(b.Content))
	for _, c := range b.Content {
		block := map[string]any{"code": c.Code, "index": c.Index, "kind": c.Kind, "label": nil, "length": c.Length}
		if c.Label != "" {
			block["label"] = c.Label
		}
		blocks = append(blocks, block)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"blake3":         b.Blake3,
		"size":           b.Size,
		"mime_type":      b.MimeType,
		"first_seen_at":  b.FirstSeenAt.UTC().Format(time.RFC3339),
		"paths":          paths,
		"metadata":       metadata,
		"content_blocks": blocks,
		"artifacts":      []any{},
		"availability": map[string]any{
			"local_sources":   nonNil(b.LocalCodes),
			"online_sources":  []string{}, // nothing holds a persistent session before daemon mode
			"holding_sources": nonNil(b.HoldingCodes),
		},
		"index_status": b.IndexStatus,
	})
	return nil
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

type markerDTO struct {
	// Name is the file name, or the directory name followed by "/".
	Name     string `json:"name"`
	Type     string `json:"type"`
	Category string `json:"category"`
	Weak     bool   `json:"weak"`
}

type countDTO struct {
	Value string `json:"value"`
	Count int64  `json:"count"`
}

type folderDTO struct {
	ID              int64       `json:"id"`
	Source          string      `json:"source"`
	Path            string      `json:"path"`
	Name            string      `json:"name"`
	ParentID        *int64      `json:"parent_id"`
	Depth           int         `json:"depth"`
	FolderCount     int         `json:"folder_count"`
	DirectFileCount int64       `json:"direct_file_count"`
	FileCount       int64       `json:"file_count"`
	DirectSize      int64       `json:"direct_size"`
	TotalSize       int64       `json:"total_size"`
	MimeTypes       []countDTO  `json:"mime_types"`
	MinMtime        *string     `json:"min_mtime"`
	MaxMtime        *string     `json:"max_mtime"`
	Markers         []markerDTO `json:"markers"`
	// Project is the project detection result; null for folders that are not
	// in a project.
	Project *projectDTO `json:"project"`
	// DependencyDir is the name of the dependency directory (vendor,
	// node_modules…) the folder is or is below; null elsewhere. Such folders are
	// never classified and their files are not indexed.
	DependencyDir *string `json:"dependency_dir"`
	// Classification is the effective decision on the folder; null when it has
	// not been classified.
	Classification *classificationDTO `json:"classification"`
	// Stale is true while the statistics do not yet reflect the latest sync.
	Stale      bool   `json:"stale"`
	ComputedAt string `json:"computed_at"`
}

type projectDTO struct {
	// Role is root (topmost project), subproject (nested, only noted) or
	// inside (a folder below a root).
	Role       string  `json:"role"`
	Type       *string `json:"type"`
	Category   *string `json:"category"`
	Confidence *string `json:"confidence"`
	// Markers are the markers that support the detection.
	Markers []string `json:"markers"`
	// RootID is the topmost enclosing project, for subprojects and inside folders.
	RootID          *int64 `json:"root_id"`
	SubprojectCount int    `json:"subproject_count"`
	// NeedsReview: detected from weak markers only, or from a dependency
	// directory alone; to be settled by the LLM.
	NeedsReview bool `json:"needs_review"`
	// ReviewReason is why, when it is not the weakness of the markers
	// ("dependency dir without manifest").
	ReviewReason *string `json:"review_reason"`
}

func (s *Server) toFolderDTO(f db.Folder) folderDTO {
	mimes := make([]countDTO, 0, len(f.MimeCounts))
	for v, n := range f.MimeCounts {
		mimes = append(mimes, countDTO{Value: v, Count: n})
	}
	sort.Slice(mimes, func(i, j int) bool {
		if mimes[i].Count != mimes[j].Count {
			return mimes[i].Count > mimes[j].Count
		}
		return mimes[i].Value < mimes[j].Value
	})
	ms := make([]markerDTO, 0, len(f.Markers))
	for _, key := range f.Markers { // stored sorted by key
		m, ok := s.markerSet().Match(key)
		if !ok {
			ms = append(ms, markerDTO{Name: key, Type: "unknown", Category: "other"})
			continue
		}
		ms = append(ms, markerDTO{Name: key, Type: m.Type, Category: m.Category, Weak: m.Weak})
	}
	var project *projectDTO
	if p := f.Project; p != nil {
		pm := p.Markers
		if pm == nil {
			pm = []string{}
		}
		project = &projectDTO{Role: p.Role, Type: p.Type, Category: p.Category, Confidence: p.Confidence, Markers: pm,
			RootID: p.RootID, SubprojectCount: p.SubprojectCount, NeedsReview: p.NeedsReview, ReviewReason: p.ReviewReason}
	}
	return folderDTO{
		Classification: toClassificationDTO(f.Class),
		Project:        project,
		DependencyDir:  f.DependencyDir,
		ID:             f.ID, Source: f.SourceCode, Path: f.Path, Name: f.Name, ParentID: f.ParentID, Depth: f.Depth,
		FolderCount: f.FolderCount, DirectFileCount: f.DirectFileCount, FileCount: f.FileCount,
		DirectSize: f.DirectSize, TotalSize: f.TotalSize, MimeTypes: mimes,
		MinMtime: rfc3339Ptr(f.MinMtime), MaxMtime: rfc3339Ptr(f.MaxMtime), Markers: ms,
		Stale: f.Stale(), ComputedAt: f.UpdatedAt.UTC().Format(time.RFC3339),
	}
}

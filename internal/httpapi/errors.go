package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
)

// Error codes. They are a closed, documented enum (docs/api.md): clients must
// tolerate codes added by a newer server.
const (
	CodeBadRequest        = "bad_request"            // 400 malformed request
	CodeMissingToken      = "missing_token"          // 401
	CodeInvalidToken      = "invalid_token"          // 401 bad, expired, revoked, or machine token
	CodeForbidden         = "forbidden"              // 403
	CodeNotFound          = "not_found"              // 404 unknown route
	CodeSourceNotFound    = "source_not_found"       // 404
	CodeFolderNotFound    = "folder_not_found"       // 404
	CodeBlobNotFound      = "blob_not_found"         // 404
	CodeMethodNotAllowed  = "method_not_allowed"     // 405
	CodeFoldersNotBuilt   = "folders_not_built"      // 409 statistics of the source are being computed
	CodeNothingToValidate = "nothing_to_validate"    // 409 the folder has no model or marker verdict to confirm
	CodeConflict          = "conflict"               // 409 the change conflicts with what exists
	CodeStaleCard         = "stale_card"             // 409 the verdict the person reviewed is no longer the one in force; nothing was recorded
	CodeInvalidQuery      = "invalid_query"          // 422
	CodeUnknownSource     = "unknown_source"         // 422 a filter names a source that does not exist
	CodeModeUnavailable   = "mode_unavailable"       // 422 search mode not advertised in capabilities
	CodeWindowExceeded    = "result_window_exceeded" // 422
	CodeRateLimited       = "rate_limited"           // 429
	CodeInternal          = "internal"               // 500
	CodeNotReady          = "not_ready"              // 503 /readyz
	CodeEmbedderDown      = "embedder_unavailable"   // 503 the embedding service is not reachable (semantic search)
	CodeAuthUnavailable   = "auth_unavailable"       // 503 the identity provider cannot be reached
	CodeLoginDenied       = "login_denied"           // 403 the provider authenticated the user, Cafi refuses the login
	codeRequestTooLarge   = "request_too_large"      // 413
)

// apiError is an error with an HTTP status and a stable code.
type apiError struct {
	Status  int
	Code    string
	Message string
	Details map[string]any
	// cause is the internal error behind a 500: logged (redacted), never sent.
	cause error
}

func (e *apiError) Error() string { return e.Code + ": " + e.Message }

func errf(status int, code, msg string) *apiError {
	return &apiError{Status: status, Code: code, Message: msg}
}

func (e *apiError) with(k string, v any) *apiError {
	if e.Details == nil {
		e.Details = map[string]any{}
	}
	e.Details[k] = v
	return e
}

type errorBody struct {
	Error struct {
		RequestID string         `json:"request_id"`
		Code      string         `json:"code"`
		Message   string         `json:"message"`
		Details   map[string]any `json:"details,omitempty"`
	} `json:"error"`
}

func writeAPIError(w http.ResponseWriter, e *apiError) {
	var b errorBody
	if sw, ok := w.(*statusWriter); ok {
		sw.code, sw.cause = e.Code, e.cause
	}
	b.Error.RequestID = w.Header().Get("X-Request-ID")
	b.Error.Code, b.Error.Message, b.Error.Details = e.Code, e.Message, e.Details
	writeJSON(w, e.Status, b)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func isErr(err, target error) bool { return errors.Is(err, target) }

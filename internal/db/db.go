package db

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/VincentChalnot/cafi/internal/markers"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Queries runs the same decision and validation queries on a pool or on a
// caller-owned transaction. Transactional code cannot silently use the pool.
type Queries struct {
	Conn interface {
		Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
		Query(context.Context, string, ...any) (pgx.Rows, error)
		QueryRow(context.Context, string, ...any) pgx.Row
	}
}

// DB wraps a pgx connection pool and provides database operations.
type DB struct {
	Queries
	Pool *pgxpool.Pool
	// Markers is the project marker table used to detect projects when folders
	// are computed; markers.Default() when nil.
	Markers *markers.Set
}

func (d *DB) markerSet() *markers.Set {
	if d.Markers != nil {
		return d.Markers
	}
	return markers.Default()
}

// New creates a new DB instance from an existing pool.
func New(pool *pgxpool.Pool) *DB {
	return &DB{Queries: Queries{Conn: pool}, Pool: pool}
}

// migrationsDir is the path of embedded goose SQL migrations within the
// embed.FS. Goose resolves them relative to the SetBaseFS filesystem.
const migrationsDir = "migrations"

// stdlibDB opens a database/sql connection backed by pgx, reusing the pool's
// connection config so goose and the application share credentials.
func (d *DB) stdlibDB() (*sql.DB, error) {
	if err := goose.SetDialect("postgres"); err != nil {
		return nil, fmt.Errorf("setting goose dialect: %w", err)
	}
	return stdlib.OpenDB(*d.Pool.Config().ConnConfig), nil
}

// migrationsFSRoot returns the embedded migrations rooted at their own
// directory so goose sees the .sql files at the FS root.
func migrationsFSRoot() (fs.FS, error) {
	return fs.Sub(migrationsFS, migrationsDir)
}

// RunMigrations applies all pending embedded migrations via goose.
func (d *DB) RunMigrations(ctx context.Context) error {
	return d.Up(ctx)
}

// newMigrationProvider builds a goose provider over the embedded migrations.
// The returned cleanup closes the underlying database/sql connection and must
// be called when the provider is no longer needed.
func (d *DB) newMigrationProvider() (*goose.Provider, func(), error) {
	sqlDB, err := d.stdlibDB()
	if err != nil {
		return nil, nil, err
	}
	fsys, err := migrationsFSRoot()
	if err != nil {
		_ = sqlDB.Close()
		return nil, nil, fmt.Errorf("locating migrations: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, fsys)
	if err != nil {
		_ = sqlDB.Close()
		return nil, nil, fmt.Errorf("creating migration provider: %w", err)
	}
	return provider, func() { _ = sqlDB.Close() }, nil
}

// Up applies all pending migrations.
func (d *DB) Up(ctx context.Context) error {
	provider, cleanup, err := d.newMigrationProvider()
	if err != nil {
		return err
	}
	defer cleanup()
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("running migrations: %w", err)
	}
	return nil
}

// Down rolls back the most recently applied migration.
func (d *DB) Down(ctx context.Context) error {
	provider, cleanup, err := d.newMigrationProvider()
	if err != nil {
		return err
	}
	defer cleanup()
	if _, err := provider.Down(ctx); err != nil {
		return fmt.Errorf("rolling back migration: %w", err)
	}
	return nil
}

// Status reports applied and pending migrations to stdout.
func (d *DB) Status(ctx context.Context) error {
	provider, cleanup, err := d.newMigrationProvider()
	if err != nil {
		return err
	}
	defer cleanup()
	res, err := provider.Status(ctx)
	if err != nil {
		return fmt.Errorf("querying migration status: %w", err)
	}
	for _, s := range res {
		fmt.Printf("%-6s %-40s %s\n", stateLabel(s.State), filepath.Base(s.Source.Path), appliedAtStr(s.AppliedAt))
	}
	return nil
}

// appliedAtStr formats the application timestamp for the status report.
func appliedAtStr(t time.Time) string {
	if t.IsZero() {
		return "pending"
	}
	return t.Format("2006-01-02 15:04:05")
}

// stateLabel renders a short label for a migration state.
func stateLabel(state goose.State) string {
	switch state {
	case goose.StateApplied:
		return "applied"
	default:
		return string(state)
	}
}

// CreateMigration writes a new, empty goose SQL migration into dir, choosing
// the next sequential version after the highest existing one. It operates on
// the real filesystem (a dev-time concern) rather than the embedded FS.
func CreateMigration(dir, name string) (string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", fmt.Errorf("reading migration dir %q: %w", dir, err)
	}
	var maxVersion int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		var v int64
		if _, err := fmt.Sscanf(e.Name(), "%d_", &v); err != nil {
			continue
		}
		if v > maxVersion {
			maxVersion = v
		}
	}
	filename := fmt.Sprintf("%05d_%s.sql", maxVersion+1, name)
	path := filepath.Join(dir, filename)
	content := "-- +goose Up\n-- +goose StatementBegin\n\n-- +goose StatementEnd\n\n-- +goose Down\n-- +goose StatementBegin\n\n-- +goose StatementEnd\n"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return "", fmt.Errorf("writing migration %q: %w", path, err)
	}
	return path, nil
}

// --- Users ---

// CreateUser inserts a new user row and returns the generated ID.
func (d *DB) CreateUser(ctx context.Context, username string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx,
		`INSERT INTO users (username) VALUES ($1) RETURNING id`, username).Scan(&id)
	return id, err
}

// DeleteUser removes a user by username.
func (d *DB) DeleteUser(ctx context.Context, username string) error {
	ct, err := d.Pool.Exec(ctx, `DELETE FROM users WHERE username = $1`, username)
	if err != nil {
		return err
	}
	if ct.RowsAffected() == 0 {
		return fmt.Errorf("user %q not found", username)
	}
	return nil
}

// GetUserID returns the user ID for a given username.
func (d *DB) GetUserID(ctx context.Context, username string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx, `SELECT id FROM users WHERE username = $1`, username).Scan(&id)
	return id, err
}

// ListUsers returns all usernames.
func (d *DB) ListUsers(ctx context.Context) ([]string, error) {
	rows, err := d.Pool.Query(ctx, `SELECT username FROM users ORDER BY username`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// --- Sources ---

// CreateSource inserts a new source and returns the generated ID.
func (d *DB) CreateSource(ctx context.Context, userID int, code string, strategy int, path *string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx,
		`INSERT INTO sources (user_id, code, strategy, path) VALUES ($1, $2, $3, $4) RETURNING id`,
		userID, code, strategy, path).Scan(&id)
	return id, err
}

// DeleteSource retires a source, retaining its immutable history.
func (d *DB) DeleteSource(ctx context.Context, userID int, code string) error {
	ct, err := d.Pool.Exec(ctx,
		`UPDATE sources SET retired_at=now(), strategy=0, path=NULL WHERE user_id = $1 AND code = $2 AND retired_at IS NULL`, userID, code)
	if err != nil {
		return err
	}
	if ct.RowsAffected() == 0 {
		return fmt.Errorf("source %q not found for user %d", code, userID)
	}
	return nil
}

// UpdateSource updates strategy and/or path on a source.
func (d *DB) UpdateSource(ctx context.Context, userID int, code string, strategy int, path *string) error {
	ct, err := d.Pool.Exec(ctx,
		`UPDATE sources SET strategy = $1, path = $2 WHERE user_id = $3 AND code = $4 AND retired_at IS NULL`,
		strategy, path, userID, code)
	if err != nil {
		return err
	}
	if ct.RowsAffected() == 0 {
		return fmt.Errorf("source %q not found for user %d", code, userID)
	}
	return nil
}

// GetSourceID returns the source ID for a user_id and code.
func (d *DB) GetSourceID(ctx context.Context, userID int, code string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx,
		`SELECT id FROM sources WHERE user_id = $1 AND code = $2 AND retired_at IS NULL`, userID, code).Scan(&id)
	return id, err
}

// SourceInfo holds basic information about a source.
type SourceInfo struct {
	ID       int
	UserID   int
	Username string
	Code     string
	Strategy int
	Path     *string
}

// ListSources returns all sources.
func (d *DB) ListSources(ctx context.Context) ([]SourceInfo, error) {
	rows, err := d.Pool.Query(ctx,
		`SELECT s.id, s.user_id, u.username, s.code, s.strategy, s.path
		 FROM sources s
		 JOIN users u ON s.user_id = u.id WHERE s.retired_at IS NULL
		 ORDER BY s.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var sources []SourceInfo
	for rows.Next() {
		var s SourceInfo
		if err := rows.Scan(&s.ID, &s.UserID, &s.Username, &s.Code, &s.Strategy, &s.Path); err != nil {
			return nil, err
		}
		sources = append(sources, s)
	}
	return sources, rows.Err()
}

// --- Tokens ---

// CreateToken inserts a token and returns the generated ID.
func (d *DB) CreateToken(ctx context.Context, userID int, name, tokenHash string, expireAt string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx,
		`INSERT INTO tokens (user_id, name, token_hash, expire_at)
		 VALUES ($1, $2, $3, $4::timestamptz) RETURNING id`,
		userID, name, tokenHash, expireAt).Scan(&id)
	return id, err
}

// DeleteToken removes a token by user_id and name.
func (d *DB) DeleteToken(ctx context.Context, userID int, name string) error {
	ct, err := d.Pool.Exec(ctx,
		`DELETE FROM tokens WHERE user_id = $1 AND name = $2`, userID, name)
	if err != nil {
		return err
	}
	if ct.RowsAffected() == 0 {
		return fmt.Errorf("token %q not found for user %d", name, userID)
	}
	return nil
}

// RefreshToken atomically replaces the token hash for a token.
func (d *DB) RefreshToken(ctx context.Context, userID int, name, tokenHash string, expireAt string) error {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	ct, err := tx.Exec(ctx,
		`UPDATE tokens SET token_hash = $1, expire_at = $2::timestamptz WHERE user_id = $3 AND name = $4`,
		tokenHash, expireAt, userID, name)
	if err != nil {
		return err
	}
	if ct.RowsAffected() == 0 {
		return fmt.Errorf("token %q not found for user %d", name, userID)
	}
	return tx.Commit(ctx)
}

// GetTokenID returns the token ID for a user_id and name.
func (d *DB) GetTokenID(ctx context.Context, userID int, name string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx,
		`SELECT id FROM tokens WHERE user_id = $1 AND name = $2`, userID, name).Scan(&id)
	return id, err
}

// AddTokenSources adds source_id entries to token_sources.
func (d *DB) AddTokenSources(ctx context.Context, tokenID int, sourceIDs []int) error {
	for _, sid := range sourceIDs {
		_, err := d.Pool.Exec(ctx,
			`INSERT INTO token_sources (token_id, source_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
			tokenID, sid)
		if err != nil {
			return err
		}
	}
	return nil
}

// RemoveTokenSources removes source_id entries from token_sources.
func (d *DB) RemoveTokenSources(ctx context.Context, tokenID int, sourceIDs []int) error {
	for _, sid := range sourceIDs {
		_, err := d.Pool.Exec(ctx,
			`DELETE FROM token_sources WHERE token_id = $1 AND source_id = $2`,
			tokenID, sid)
		if err != nil {
			return err
		}
	}
	return nil
}

// --- Auth token resolution ---

// TokenInfo holds the token hash, user_id, and linked source IDs for auth.
type TokenInfo struct {
	ID        int
	UserID    int
	Username  string
	Name      string
	TokenHash string
	ExpireAt  time.Time
	SourceIDs []int
}

// GetAllTokens retrieves all tokens.
func (d *DB) GetAllTokens(ctx context.Context) ([]TokenInfo, error) {
	rows, err := d.Pool.Query(ctx,
		`SELECT t.id, t.user_id, u.username, t.name, t.token_hash, t.expire_at
		 FROM tokens t
		 JOIN users u ON t.user_id = u.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tokens []TokenInfo
	for rows.Next() {
		var ti TokenInfo
		if err := rows.Scan(&ti.ID, &ti.UserID, &ti.Username, &ti.Name, &ti.TokenHash, &ti.ExpireAt); err != nil {
			return nil, err
		}
		tokens = append(tokens, ti)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Load source_ids for each token
	for i := range tokens {
		srcRows, err := d.Pool.Query(ctx,
			`SELECT source_id FROM token_sources WHERE token_id = $1`, tokens[i].ID)
		if err != nil {
			return nil, err
		}
		for srcRows.Next() {
			var sid int
			if err := srcRows.Scan(&sid); err != nil {
				srcRows.Close()
				return nil, err
			}
			tokens[i].SourceIDs = append(tokens[i].SourceIDs, sid)
		}
		srcRows.Close()
		if err := srcRows.Err(); err != nil {
			return nil, err
		}
	}
	return tokens, nil
}

// GetTokenByID fetches a single token by id for authentication, including its
// linked source IDs and expiry. It returns (nil, nil) when the token does not
// exist so the caller can distinguish "not found" from a real error.
func (d *DB) GetTokenByID(ctx context.Context, id int) (*TokenInfo, error) {
	var ti TokenInfo
	err := d.Pool.QueryRow(ctx,
		`SELECT t.id, t.user_id, u.username, t.name, t.token_hash, t.expire_at
		 FROM tokens t
		 JOIN users u ON t.user_id = u.id
		 WHERE t.id = $1`, id).
		Scan(&ti.ID, &ti.UserID, &ti.Username, &ti.Name, &ti.TokenHash, &ti.ExpireAt)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	srcRows, err := d.Pool.Query(ctx,
		`SELECT source_id FROM token_sources WHERE token_id = $1`, ti.ID)
	if err != nil {
		return nil, err
	}
	defer srcRows.Close()
	for srcRows.Next() {
		var sid int
		if err := srcRows.Scan(&sid); err != nil {
			return nil, err
		}
		ti.SourceIDs = append(ti.SourceIDs, sid)
	}
	if err := srcRows.Err(); err != nil {
		return nil, err
	}
	return &ti, nil
}

// GetSourceCodeToID returns a map of source code to source ID for the given source IDs.
func (d *DB) GetSourceCodeToID(ctx context.Context, sourceIDs []int) (map[string]int, error) {
	result := make(map[string]int)
	for _, sid := range sourceIDs {
		var code string
		err := d.Pool.QueryRow(ctx, `SELECT code FROM sources WHERE id = $1 AND retired_at IS NULL`, sid).Scan(&code)
		if err != nil {
			return nil, err
		}
		result[code] = sid
	}
	return result, nil
}

// --- Blobs ---

// UpsertBlob inserts a blob row if it does not exist and returns its ID.
func (d *DB) UpsertBlob(ctx context.Context, sourceID int, blake3, mimeType string, size int64) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx,
		`INSERT INTO blobs (owner_id, blake3, mime_type, size)
		 SELECT user_id, $1, $2, $3 FROM sources WHERE id=$4 AND retired_at IS NULL
		 ON CONFLICT (owner_id, blake3) DO UPDATE SET blake3 = EXCLUDED.blake3
		 RETURNING id`,
		blake3, mimeType, size, sourceID).Scan(&id)
	return id, err
}

// --- File Paths ---

// Path changes and policy invalidation must become visible in the same commit.
// In particular an ACK, a new queue row or a worker wakeup cannot come first.
const invalidateFolders = `UPDATE sources SET index_generation = index_generation + 1,
	index_changed_at = greatest(clock_timestamp(), folders_built_at + interval '1 microsecond')
	WHERE id = $1`

// UpsertFilePath inserts or updates a file path entry.
func (d *DB) UpsertFilePath(ctx context.Context, sourceID int, folder, filename string, blobID int, mtime int64) error {
	_, err := d.Pool.Exec(ctx,
		`WITH mutation AS (INSERT INTO file_paths (source_id, folder, filename, blob_id, mtime, last_seen_at, deleted_at)
		 VALUES ($1, $2, $3, $4, $5, now(), NULL)
		 ON CONFLICT (source_id, folder, filename) DO UPDATE SET
		    blob_id = EXCLUDED.blob_id,
		    mtime = EXCLUDED.mtime,
		    last_seen_at = now(),
		    deleted_at = NULL) `+invalidateFolders,
		sourceID, folder, filename, blobID, mtime)
	return err
}

// MarkFileDeleted sets deleted_at on a file path entry.
func (d *DB) MarkFileDeleted(ctx context.Context, sourceID int, folder, filename string) error {
	_, err := d.Pool.Exec(ctx,
		`WITH mutation AS (UPDATE file_paths SET deleted_at = now()
		 WHERE source_id = $1 AND folder = $2 AND filename = $3 AND deleted_at IS NULL RETURNING 1)
		 `+invalidateFolders+` AND EXISTS (SELECT 1 FROM mutation)`,
		sourceID, folder, filename)
	return err
}

// FilePathRow represents a row from file_paths joined with blobs.
type FilePathRow struct {
	SourceID int
	Folder   string
	Filename string
	Blake3   string
	MimeType *string
	Size     int64
	Mtime    int64
}

// QueryFilePaths queries file_paths joined with blobs. Supports optional source ID list and LIKE filter.
func (d *DB) QueryFilePaths(ctx context.Context, sourceIDs []int, likePattern string) ([]FilePathRow, error) {
	query := `SELECT fp.source_id, fp.folder, fp.filename, b.blake3, b.mime_type, b.size, fp.mtime
	          FROM file_paths fp
	          JOIN blobs b ON fp.blob_id = b.id
	          WHERE fp.deleted_at IS NULL`
	var args []any

	if len(sourceIDs) > 0 {
		query += fmt.Sprintf(" AND fp.source_id = ANY($%d)", len(args)+1)
		args = append(args, sourceIDs)
	}
	if likePattern != "" {
		query += fmt.Sprintf(" AND (fp.folder || '/' || fp.filename) LIKE $%d", len(args)+1)
		args = append(args, likePattern)
	}
	query += " ORDER BY fp.source_id, fp.folder, fp.filename"

	rows, err := d.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var results []FilePathRow
	for rows.Next() {
		var r FilePathRow
		if err := rows.Scan(&r.SourceID, &r.Folder, &r.Filename, &r.Blake3, &r.MimeType, &r.Size, &r.Mtime); err != nil {
			return nil, err
		}
		results = append(results, r)
	}
	return results, rows.Err()
}

// DeleteFilePathsBySource removes all file_paths for a specific source.
func (d *DB) DeleteFilePathsBySource(ctx context.Context, sourceID int) error {
	_, err := d.Pool.Exec(ctx, `DELETE FROM file_paths WHERE source_id = $1`, sourceID)
	return err
}

// DeleteSourceByID removes a source by its integer ID.
func (d *DB) DeleteSourceByID(ctx context.Context, sourceID int) error {
	_, err := d.Pool.Exec(ctx, `UPDATE sources SET retired_at=now(), strategy=0, path=NULL WHERE id = $1 AND retired_at IS NULL`, sourceID)
	return err
}

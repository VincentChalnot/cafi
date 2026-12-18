// Package sist2 reads sist2 indexes (https://github.com/sist2app/sist2) for
// the importer.
//
// Two layouts are supported, both opened read-only and immutable:
//
//   - the SQLite search index written by `sist2 sqlite-index`
//     (table document_index: id, index_id, size, name, path, mtime, mime,
//     json_data). The path of a file is path + "/" + name + "." + extension,
//     the extension being in json_data. Versions up to 4.0.2 keep the text
//     (json_data.content) in this file; later versions keep it only in the scan
//     index (see below), and the search index then yields metadata, no text.
//   - the scan index written by `sist2 scan` (table document: id, parent, mime
//     (a foreign key), path (complete, with the extension), mtime, size,
//     json_data; table descriptor: version and scan root). It always carries
//     the text, and the version of sist2.
//
// Only metadata that the document records itself is read; nothing is
// extracted from the files.
package sist2

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	_ "modernc.org/sqlite" // pure-Go driver: the server is built with CGO disabled

	"github.com/VincentChalnot/cafi/internal/importer"
)

// Layout of an index file.
type Layout string

const (
	LayoutSearchIndex Layout = "search-index" // sqlite-index output (document_index)
	LayoutScanIndex   Layout = "scan-index"   // scan output (document)
)

// Source implements importer.Source over a sist2 index.
type Source struct {
	db      *sql.DB
	layout  Layout
	version string
	skipped map[string]int64
}

// archiveMember matches the path of a file inside an archive: the archive's
// own path, a '#', then the member ("a/b.zip#/inner.txt"). A directory named
// "C#" does not match: the part before '#' must end with an extension.
var archiveMember = regexp.MustCompile(`\.[A-Za-z0-9]+#(/|$)`)

// Open opens an index read-only. The file is never modified: SQLite is told
// the file is immutable, so no journal or lock file is created next to it.
func Open(path string) (*Source, error) {
	dsn := "file:" + (&urlPath{path}).escape() + "?mode=ro&immutable=1"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	s := &Source{db: db, skipped: map[string]int64{}}
	ctx := context.Background()
	has := func(table string) bool {
		var n int
		_ = db.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&n)
		return n > 0
	}
	switch {
	case has("document_index"):
		s.layout = LayoutSearchIndex
		if err := requireColumns(ctx, db, "document_index", "id", "size", "name", "path", "mtime", "mime", "json_data"); err != nil {
			_ = db.Close()
			return nil, err
		}
		s.version = "search-index (version not recorded)"
	case has("document") && has("descriptor"):
		s.layout = LayoutScanIndex
		if err := requireColumns(ctx, db, "document", "id", "parent", "mime", "path", "mtime", "size", "json_data"); err != nil {
			_ = db.Close()
			return nil, err
		}
		var maj, min, pat int
		if err := db.QueryRowContext(ctx, `SELECT version_major, version_minor, version_patch FROM descriptor LIMIT 1`).Scan(&maj, &min, &pat); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("reading the sist2 descriptor: %w", err)
		}
		s.version = fmt.Sprintf("%d.%d.%d", maj, min, pat)
	default:
		_ = db.Close()
		return nil, fmt.Errorf("%s is not a sist2 SQLite index (neither document_index nor document+descriptor found)", path)
	}
	return s, nil
}

// Close closes the index.
func (s *Source) Close() error { return s.db.Close() }

// Layout returns the layout found.
func (s *Source) Layout() Layout { return s.layout }

func (s *Source) Kind() string              { return importer.KindSist2 }
func (s *Source) Version() string           { return s.version }
func (s *Source) Skipped() map[string]int64 { return s.skipped }

func requireColumns(ctx context.Context, db *sql.DB, table string, want ...string) error {
	rows, err := db.QueryContext(ctx, `SELECT name FROM pragma_table_info(?)`, table)
	if err != nil {
		return err
	}
	defer rows.Close()
	have := map[string]bool{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return err
		}
		have[n] = true
	}
	for _, w := range want {
		if !have[w] {
			return fmt.Errorf("sist2 table %s has no column %q: unsupported sist2 index format", table, w)
		}
	}
	return rows.Err()
}

// Scan implements importer.Source.
func (s *Source) Scan(ctx context.Context, fn func(importer.Meta) error) error {
	var query string
	switch s.layout {
	case LayoutSearchIndex:
		query = `SELECT id, size, name, path, mtime, mime, json_extract(json_data,'$.extension'), json_extract(json_data,'$.checksum') FROM document_index`
	default:
		query = `SELECT d.id, d.size, '', d.path, d.mtime, m.name, '', json_extract(d.json_data,'$.checksum') FROM document d LEFT JOIN mime m ON m.id = d.mime WHERE d.parent IS NULL`
	}
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, size, mtime int64
		var name, dir string
		var mime, ext, sum sql.NullString
		if err := rows.Scan(&id, &size, &name, &dir, &mtime, &mime, &ext, &sum); err != nil {
			return err
		}
		full := dir
		if s.layout == LayoutSearchIndex {
			full = name
			if ext.String != "" {
				full += "." + ext.String
			}
			if dir != "" {
				full = dir + "/" + full
			}
		}
		if archiveMember.MatchString(full) {
			s.skipped["archive_member"]++
			continue
		}
		m := importer.Meta{ExternalID: fmt.Sprint(id), Path: full, Size: size, Mtime: mtime, Mime: mime.String}
		if h := sum.String; h != "" {
			m.HashValue = h
			switch len(h) {
			case 40:
				m.HashAlgo = "sha1"
			case 32:
				m.HashAlgo = "md5"
			case 64:
				m.HashAlgo = "sha256"
			default:
				m.HashAlgo = "unknown"
			}
		}
		if err := fn(m); err != nil {
			return err
		}
	}
	if s.layout == LayoutScanIndex {
		var n int64
		if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM document WHERE parent IS NOT NULL`).Scan(&n); err == nil && n > 0 {
			s.skipped["archive_member"] += n
		}
	}
	return rows.Err()
}

// metadataDrop are the json_data keys that are not metadata.
var metadataDrop = map[string]bool{"content": true, "name": true, "path": true, "extension": true, "checksum": true}

// Details implements importer.Source.
func (s *Source) Details(ctx context.Context, ids []string, fn func(importer.Detail) error) error {
	if len(ids) == 0 {
		return nil
	}
	table := "document_index"
	mime := "mime"
	join := ""
	if s.layout == LayoutScanIndex {
		table, mime, join = "document d", "m.name", " LEFT JOIN mime m ON m.id = d.mime"
	}
	idCol := "id"
	if s.layout == LayoutScanIndex {
		idCol = "d.id"
	}
	jsonCol := "json_data"
	if s.layout == LayoutScanIndex {
		jsonCol = "d.json_data"
	}
	ph := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`SELECT %s, %s, %s FROM %s%s WHERE %s IN (%s)`, idCol, mime, jsonCol, table, join, idCol, ph), args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var mt sql.NullString
		var raw string
		if err := rows.Scan(&id, &mt, &raw); err != nil {
			return err
		}
		d, err := parseDetail(fmt.Sprint(id), mt.String, raw)
		if err != nil {
			return err
		}
		if err := fn(d); err != nil {
			return err
		}
	}
	return rows.Err()
}

func parseDetail(id, mime, raw string) (importer.Detail, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		return importer.Detail{}, fmt.Errorf("document %s: invalid json_data: %w", id, err)
	}
	d := importer.Detail{ExternalID: id}
	if c, ok := doc["content"]; ok {
		var text string
		if err := json.Unmarshal(c, &text); err == nil && text != "" {
			// sist2 has no separate OCR field: the text of an image can only come from OCR.
			kind := "text"
			if strings.HasPrefix(mime, "image/") {
				kind = "ocr"
			}
			d.Texts = map[string]string{kind: text}
		}
	}
	meta := map[string]json.RawMessage{}
	for k, v := range doc {
		if !metadataDrop[k] {
			meta[k] = v
		}
	}
	if len(meta) > 0 {
		b, _ := json.Marshal(meta)
		d.Metadata = b
	}
	return d, nil
}

// urlPath escapes a file path for a sqlite "file:" URI.
type urlPath struct{ p string }

func (u *urlPath) escape() string {
	r := strings.NewReplacer("%", "%25", "?", "%3f", "#", "%23", " ", "%20")
	return r.Replace(u.p)
}

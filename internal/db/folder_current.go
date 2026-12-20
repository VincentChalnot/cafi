package db

import (
	"context"
	"fmt"
)

// RebuildFolderCurrentDecisions recomputes the stored effective decision of the folders of one source (every source
// when sourceID is 0) from the decisions history, which stays the source of truth, and returns how many folders
// have one. The triggers of migration 00097 keep the table exact; this is for a table that is suspected to have
// drifted (a restore, a hand-made change) and for the migration's backfill.
func (d *DB) RebuildFolderCurrentDecisions(ctx context.Context, sourceID int) (int64, error) {
	var n int64
	err := d.Pool.QueryRow(ctx, `SELECT rebuild_folder_current_decisions(nullif($1, 0))`, sourceID).Scan(&n)
	return n, err
}

// FolderCurrentDecisionsDrift counts the folders whose stored decision is not the one the history gives (the rule of
// the view current_decisions), in one source (all when sourceID is 0). Zero when the table is exact.
func (d *DB) FolderCurrentDecisionsDrift(ctx context.Context, sourceID int) (int64, error) {
	var n int64
	err := d.Pool.QueryRow(ctx, `
		WITH want AS (
		    SELECT source_id, path, id FROM current_decisions
		     WHERE node_type = 'folder' AND ($1 = 0 OR source_id = $1)
		), have AS (
		    SELECT source_id, path, decision_id AS id FROM folder_current_decisions WHERE $1 = 0 OR source_id = $1
		)
		SELECT count(*) FROM want w FULL JOIN have h ON h.source_id = w.source_id AND h.path = w.path
		 WHERE w.id IS DISTINCT FROM h.id`, sourceID).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("folder decisions drift: %w", err)
	}
	return n, nil
}

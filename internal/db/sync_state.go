package db

import "context"

// BeginSourceSync records that a sync session opened on the sources. The first session of a burst resets the
// counters and the error; a second one on a source already syncing only joins it.
func (d *DB) BeginSourceSync(ctx context.Context, sourceIDs []int) error {
	_, err := d.Pool.Exec(ctx, `UPDATE sources SET
		sync_started_at     = CASE WHEN sync_active = 0 THEN now() ELSE sync_started_at END,
		sync_finished_at    = CASE WHEN sync_active = 0 THEN NULL ELSE sync_finished_at END,
		sync_files_received = CASE WHEN sync_active = 0 THEN 0 ELSE sync_files_received END,
		sync_error          = CASE WHEN sync_active = 0 THEN NULL ELSE sync_error END,
		sync_active         = sync_active + 1
		WHERE id = ANY($1)`, sourceIDs)
	return err
}

// AddSourceSyncProgress adds to the number of events a session recorded, per source.
func (d *DB) AddSourceSyncProgress(ctx context.Context, received map[int]int64) error {
	if len(received) == 0 {
		return nil
	}
	ids := make([]int, 0, len(received))
	counts := make([]int64, 0, len(received))
	for id, n := range received {
		ids = append(ids, id)
		counts = append(counts, n)
	}
	_, err := d.Pool.Exec(ctx, `UPDATE sources s SET sync_files_received = s.sync_files_received + c.n
		FROM unnest($1::int[], $2::bigint[]) AS c(id, n) WHERE s.id = c.id`, ids, counts)
	return err
}

// EndSourceSync records that a session closed on the sources, with the class of its failure ("" for none). The
// burst is over, and its end time is set, when the last open session closes.
func (d *DB) EndSourceSync(ctx context.Context, sourceIDs []int, failure string) error {
	_, err := d.Pool.Exec(ctx, `UPDATE sources SET
		sync_finished_at = CASE WHEN sync_active <= 1 THEN now() ELSE sync_finished_at END,
		sync_error       = coalesce(sync_error, NULLIF($2, '')),
		sync_active      = greatest(sync_active - 1, 0)
		WHERE id = ANY($1) AND sync_active > 0`, sourceIDs, failure)
	return err
}

// InterruptSourceSyncs ends the sessions that were open when the server stopped: their streams are gone
// whatever the client does next. Called once at start-up.
func (d *DB) InterruptSourceSyncs(ctx context.Context) error {
	_, err := d.Pool.Exec(ctx, `UPDATE sources SET sync_active = 0, sync_finished_at = now(), sync_error = coalesce(sync_error, 'server restarted')
		WHERE sync_active > 0`)
	return err
}

package db

import "context"

// MarkTidyStale flags the live operations of tidy plans whose basis no longer matches the index, the
// verdicts, the layout or the taxonomy, and records why in the operation's history. It is set-based:
// one statement for any number of operations. planID 0 sweeps every plan that is not archived.
// It returns how many operations became stale.
func (d Queries) MarkTidyStale(ctx context.Context, planID int64, layoutHash, taxonomyVer string) (int, error) {
	tag, err := d.Conn.Exec(ctx, `
		WITH plans AS MATERIALIZED (
            SELECT id FROM tidy_plans WHERE status <> 'archived' AND ($1 = 0 OR id = $1) ORDER BY id FOR UPDATE
        ), checked AS (
		    SELECT o.id, o.state,
		           CASE
		             WHEN o.node_type = 'folder' AND (f.id IS NULL OR f.file_count = 0) THEN 'src_gone'
		             WHEN o.node_type = 'file' AND NOT EXISTS (
		                   SELECT 1 FROM file_paths fp JOIN blobs b ON b.id = fp.blob_id
		                    WHERE fp.source_id = o.src_source_id AND fp.deleted_at IS NULL AND b.blake3 = o.blake3
		                      AND fp.folder = regexp_replace(o.src_path, '/?[^/]*$', '')
		                      AND fp.filename = regexp_replace(o.src_path, '^.*/', '')) THEN 'src_gone'
		             WHEN o.node_type = 'folder' AND (
		                   f.file_count IS DISTINCT FROM (o.basis->>'file_count')::bigint
		                OR f.total_size IS DISTINCT FROM (o.basis->>'total_size')::bigint
		                OR f.max_mtime IS DISTINCT FROM (o.basis->>'max_mtime')::bigint
		                OR coalesce(f.direct_sig, '') <> coalesce(o.basis->>'folder_sig', '')) THEN 'src_changed'
		             WHEN o.node_type = 'folder' AND coalesce(cd.id, 0) <> coalesce((o.basis->>'decision_id')::bigint, 0) THEN 'decision_changed'
		             WHEN o.node_type = 'folder' AND coalesce(f.project_role, '') <> coalesce(o.basis->>'project_role', '') THEN 'detection_changed'
		             WHEN o.node_type = 'folder' AND o.basis->>'layout' <> $2 THEN 'rule_changed'
		             WHEN o.node_type = 'folder' AND o.basis->>'taxonomy' <> $3 THEN 'taxonomy_changed'
		           END AS reason
		      FROM tidy_ops o
		      JOIN plans p ON p.id = o.plan_id
		      JOIN sources s ON s.id = o.src_source_id
		      LEFT JOIN folders f ON o.node_type = 'folder' AND f.source_id = o.src_source_id AND f.path = o.src_path
		      `+FolderDecisionLateral+`
		     WHERE o.state IN ('proposed', 'accepted', 'edited') AND o.stale_at IS NULL AND ($1 = 0 OR o.plan_id = $1)
		), marked AS (
		    UPDATE tidy_ops o SET stale_at = now(), stale_reason = c.reason
		      FROM checked c WHERE o.id = c.id AND c.reason IS NOT NULL
		    RETURNING o.id, o.plan_id, o.state, c.reason
		), bumped AS (
		    UPDATE tidy_plans SET generation = generation + 1, updated_at = now() WHERE id IN (SELECT plan_id FROM marked)
		)
		INSERT INTO tidy_op_events (op_id, event, from_state, to_state, patch)
		SELECT id, 'stale', state, state, jsonb_build_object('reason', reason) FROM marked`, planID, layoutHash, taxonomyVer)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

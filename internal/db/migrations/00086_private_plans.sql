-- +goose Up
-- A legacy delegated plan can refer to sources other than its creator's,
-- including in immutable exports and unqualified historical keep lists.
-- Retain these records for the operator; never assign them by matching a code.
ALTER TABLE tidy_plans ADD COLUMN quarantined BOOLEAN NOT NULL DEFAULT false;
UPDATE tidy_plans p SET quarantined = true
 WHERE EXISTS (SELECT FROM jsonb_array_elements_text(nullif(p.scope->'source_ids', 'null')) x(id)
                WHERE NOT EXISTS (SELECT FROM sources s WHERE s.id = x.id::int AND s.user_id = p.created_by))
    OR EXISTS (SELECT FROM tidy_ops o JOIN sources s ON s.id IN (o.src_source_id, o.dst_source_id)
                WHERE o.plan_id = p.id AND s.user_id <> p.created_by)
    OR EXISTS (SELECT FROM tidy_revisions r CROSS JOIN LATERAL jsonb_array_elements(r.ops) x
                WHERE r.plan_id = p.id AND NOT EXISTS (SELECT FROM sources s WHERE s.id = (x->>'source_id')::int AND s.user_id = p.created_by))
    OR ((SELECT count(DISTINCT user_id) FROM sources) <> 1 AND
        (EXISTS (SELECT FROM tidy_ops o WHERE o.plan_id = p.id AND o.kind = 'delete_copy') OR
         EXISTS (SELECT FROM tidy_revisions r WHERE r.plan_id = p.id AND r.ops @> '[{"kind":"delete_copy"}]')));
CREATE INDEX tidy_plans_owner ON tidy_plans(created_by, id DESC) WHERE NOT quarantined;

-- NULL denotes an unqualified single-owner review (unrestricted owner only).
-- Empty references denote ambiguous history and are not served.
ALTER TABLE tidy_ops ADD COLUMN duplicate_locations JSONB;
ALTER TABLE dedup_reviews ADD COLUMN locations JSONB;
ALTER TABLE dedup_reviews DISABLE TRIGGER dedup_reviews_no_update;
UPDATE dedup_reviews r SET locations = '[]'
 WHERE r.decided_by IS DISTINCT FROM (SELECT min(user_id) FROM sources HAVING count(DISTINCT user_id) = 1)
    OR EXISTS (SELECT FROM tidy_plans p WHERE p.id = r.plan_id AND p.quarantined);
ALTER TABLE dedup_reviews ENABLE TRIGGER dedup_reviews_no_update;
CREATE INDEX dedup_reviews_owner ON dedup_reviews(decided_by, cluster_key, id DESC);

-- +goose Down
DROP INDEX dedup_reviews_owner;
ALTER TABLE dedup_reviews DROP COLUMN locations;
ALTER TABLE tidy_ops DROP COLUMN duplicate_locations;
DROP INDEX tidy_plans_owner;
ALTER TABLE tidy_plans DROP COLUMN quarantined;

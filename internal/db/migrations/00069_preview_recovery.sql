-- +goose Up
-- Preview-only retries borrow the transfer queue, not the extraction outcome.
ALTER TABLE index_queue ADD COLUMN extraction_attempts integer, ADD COLUMN extraction_error text;

-- +goose StatementBegin
CREATE FUNCTION restore_extraction_failure() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.extraction_attempts IS NOT NULL AND NEW.status IN ('done','skipped','failed') THEN
        NEW.status := 'failed';
        NEW.attempts := NEW.extraction_attempts;
        NEW.last_error := NEW.extraction_error;
        NEW.reason := NULL;
        NEW.preview_only := false;
        NEW.extraction_attempts := NULL;
        NEW.extraction_error := NULL;
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER restore_extraction_failure BEFORE UPDATE OF status ON index_queue
    FOR EACH ROW WHEN (NEW.extraction_attempts IS NOT NULL) EXECUTE FUNCTION restore_extraction_failure();

-- +goose Down
-- Restore borrowed rows even if the server stopped with a preview in flight.
UPDATE index_queue SET status = 'failed', locked_at = NULL, locked_by = NULL WHERE extraction_attempts IS NOT NULL;
DROP TRIGGER restore_extraction_failure ON index_queue;
DROP FUNCTION restore_extraction_failure();
ALTER TABLE index_queue DROP COLUMN extraction_error, DROP COLUMN extraction_attempts;

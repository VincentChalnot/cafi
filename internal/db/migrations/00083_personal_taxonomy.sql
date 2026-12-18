-- +goose Up
-- +goose StatementBegin
ALTER TABLE theme_categories ADD COLUMN owner_id INT REFERENCES users(id) ON DELETE CASCADE;
ALTER TABLE theme_labels ADD COLUMN owner_id INT REFERENCES users(id) ON DELETE CASCADE;
ALTER TABLE label_embeddings ADD COLUMN owner_id INT REFERENCES users(id) ON DELETE CASCADE;

-- Additional login accounts do not make a single owner's archive ambiguous.
DO $$
DECLARE
    owner INT;
BEGIN
    SELECT min(user_id) INTO owner FROM sources HAVING count(DISTINCT user_id) = 1;
    IF owner IS NULL THEN
        SELECT min(id) INTO owner FROM users HAVING count(*) = 1;
    END IF;
    IF owner IS NULL THEN
        -- Quarantine ambiguous legacy rows. The new checks apply to every
        -- subsequent insert/update, without claiming these rows for anyone.
        DELETE FROM label_embeddings;
    ELSE
        UPDATE theme_categories SET owner_id = owner;
        UPDATE theme_labels SET owner_id = owner;
        UPDATE label_embeddings SET owner_id = owner;
    END IF;
END $$;

ALTER TABLE theme_categories
    ADD CONSTRAINT theme_categories_owned CHECK (owner_id IS NOT NULL) NOT VALID,
    DROP CONSTRAINT theme_categories_canonical_key,
    ADD UNIQUE (owner_id, canonical),
    ADD UNIQUE (owner_id, id);
ALTER TABLE theme_labels
    ADD CONSTRAINT theme_labels_owned CHECK (owner_id IS NOT NULL) NOT VALID,
    DROP CONSTRAINT theme_labels_pkey,
    DROP CONSTRAINT theme_labels_category_id_fkey,
    ADD UNIQUE (owner_id, label),
    ADD FOREIGN KEY (owner_id, category_id) REFERENCES theme_categories(owner_id, id) ON DELETE SET NULL (category_id);
ALTER TABLE label_embeddings
    ALTER COLUMN owner_id SET NOT NULL,
    DROP CONSTRAINT label_embeddings_pkey,
    ADD PRIMARY KEY (owner_id, model_id, label);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DO $$
BEGIN
    IF (SELECT count(*) FROM (SELECT owner_id FROM theme_categories UNION SELECT owner_id FROM theme_labels) AS owners) > 1 THEN
        RAISE EXCEPTION 'Cannot merge private taxonomies on downgrade. Export and clear them first.';
    END IF;
END $$;
DELETE FROM label_embeddings;
ALTER TABLE label_embeddings DROP COLUMN owner_id, ADD PRIMARY KEY (model_id, label);
ALTER TABLE theme_labels DROP COLUMN owner_id, ADD PRIMARY KEY (label),
    ADD FOREIGN KEY (category_id) REFERENCES theme_categories(id) ON DELETE SET NULL;
ALTER TABLE theme_categories DROP COLUMN owner_id, ADD UNIQUE (canonical);
-- +goose StatementEnd

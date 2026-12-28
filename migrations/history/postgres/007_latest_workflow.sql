ALTER TABLE coordination.workflows ADD COLUMN freshness_key varchar(64) NULL;
ALTER TABLE coordination.workflows ADD COLUMN freshness_version bigint NOT NULL DEFAULT 0;
CREATE INDEX workflows_freshness_idx ON coordination.workflows (owner_class_id,freshness_key,freshness_version);

ALTER TABLE coordination_workflows ADD COLUMN freshness_key text NULL;
ALTER TABLE coordination_workflows ADD COLUMN freshness_version integer NOT NULL DEFAULT 0;
CREATE INDEX workflows_freshness_idx ON coordination_workflows (owner_class_id,freshness_key,freshness_version);

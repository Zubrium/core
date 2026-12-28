ALTER TABLE coordination.workflows ADD COLUMN pending_until timestamptz NULL;
ALTER TABLE coordination.workflows ADD COLUMN termination_reason varchar(32) NULL;
CREATE INDEX workflows_pending_idx ON coordination.workflows (owner_class_id,state,pending_until);

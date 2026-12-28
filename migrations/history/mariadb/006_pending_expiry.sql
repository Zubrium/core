ALTER TABLE coordination_workflows ADD COLUMN pending_until datetime(6) NULL;
ALTER TABLE coordination_workflows ADD COLUMN termination_reason varchar(32) NULL;
CREATE INDEX workflows_pending_idx ON coordination_workflows (owner_class_id,state,pending_until);

ALTER TABLE coordination_tasks ADD COLUMN is_cleanup integer NOT NULL DEFAULT 0;
ALTER TABLE coordination_workflows ADD COLUMN cancel_requested integer NOT NULL DEFAULT 0;

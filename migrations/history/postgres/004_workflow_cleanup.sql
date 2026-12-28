ALTER TABLE coordination.tasks ADD COLUMN is_cleanup boolean NOT NULL DEFAULT false;
ALTER TABLE coordination.workflows ADD COLUMN cancel_requested boolean NOT NULL DEFAULT false;

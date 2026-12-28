ALTER TABLE `coordination_tasks` ADD COLUMN is_cleanup boolean NOT NULL DEFAULT 0;
ALTER TABLE `coordination_workflows` ADD COLUMN cancel_requested boolean NOT NULL DEFAULT 0;

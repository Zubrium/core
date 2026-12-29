-- Disable the enforcement of foreign-keys constraints
PRAGMA foreign_keys = off;
-- Create "new_files_objects" table
CREATE TABLE `new_files_objects` (`id` text NULL, `object_key` text NOT NULL, `metadata` text NOT NULL, `content_type` text NOT NULL, `size_bytes` integer NOT NULL, `sha256` blob NULL, `revision` integer NOT NULL DEFAULT 1, `state` text NOT NULL, `updated_at` text NOT NULL DEFAULT (core_now()), `file_class` text NOT NULL, PRIMARY KEY (`id`), CONSTRAINT `files_objects_class` CHECK (file_class IN ('critical', 'rebuildable', 'ephemeral')), CHECK (length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*'), CHECK (length(object_key)=36 AND length(replace(object_key,'-',''))=32 AND substr(object_key,9,1)='-' AND substr(object_key,14,1)='-' AND substr(object_key,19,1)='-' AND substr(object_key,24,1)='-' AND object_key NOT GLOB '*[^0-9a-f-]*'), CHECK (json_valid(metadata) AND json_type(metadata)='object'), CHECK (length(content_type) BETWEEN 3 AND 255), CHECK (size_bytes>=0), CHECK (sha256 IS NULL OR length(sha256)=32), CHECK (revision>0), CHECK (state IN ('pending','ready','deleting','failed')), CHECK (state<>'ready' OR sha256 IS NOT NULL));
-- Copy rows from old table "files_objects" to new temporary table "new_files_objects"
INSERT INTO `new_files_objects` (`id`, `object_key`, `metadata`, `content_type`, `size_bytes`, `sha256`, `revision`, `state`, `updated_at`, `file_class`) SELECT `id`, `object_key`, `metadata`, `content_type`, `size_bytes`, `sha256`, `revision`, `state`, `updated_at`, `file_class` FROM `files_objects`;
-- Drop "files_objects" table after copying rows
DROP TABLE `files_objects`;
-- Rename temporary table "new_files_objects" to "files_objects"
ALTER TABLE `new_files_objects` RENAME TO `files_objects`;
-- Create index "files_objects_object_key" to table: "files_objects"
CREATE UNIQUE INDEX `files_objects_object_key` ON `files_objects` (`object_key`);
-- Create index "objects_pending_idx" to table: "files_objects"
CREATE INDEX `objects_pending_idx` ON `files_objects` (`updated_at`, `id`) WHERE state IN ('pending','deleting','failed');
-- Create index "objects_ready_cursor_idx" to table: "files_objects"
CREATE INDEX `objects_ready_cursor_idx` ON `files_objects` (`id`) WHERE state='ready';
-- Enable back the enforcement of foreign-keys constraints
PRAGMA foreign_keys = on;

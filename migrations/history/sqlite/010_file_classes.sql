ALTER TABLE files_objects ADD COLUMN file_class TEXT NOT NULL CONSTRAINT files_objects_class CHECK (file_class IN ('critical','rebuildable','ephemeral'));

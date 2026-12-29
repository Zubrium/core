ALTER TABLE files.objects ADD COLUMN file_class text NOT NULL CONSTRAINT files_objects_class CHECK (file_class IN ('critical','rebuildable','ephemeral'));

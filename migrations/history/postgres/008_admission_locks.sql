CREATE TABLE coordination.admission_locks (class_id text NOT NULL PRIMARY KEY);
GRANT SELECT, INSERT, UPDATE, DELETE ON coordination.admission_locks TO zubrium_core_runtime;

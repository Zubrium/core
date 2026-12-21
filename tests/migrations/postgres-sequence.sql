-- These PostgreSQL objects are intentionally managed in SQL history.
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_sequences
    WHERE schemaname = 'engine_data' AND sequencename = 'revision_seq'
      AND data_type = 'bigint'::regtype AND start_value = 1 AND increment_by = 1
  ) THEN
    RAISE EXCEPTION 'Core revision sequence is missing or incompatible';
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_attrdef d
    JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum
    WHERE d.adrelid = 'engine_data.records'::regclass AND a.attname = 'revision'
      AND pg_get_expr(d.adbin, d.adrelid) = 'nextval(''engine_data.revision_seq''::regclass)'
  ) THEN
    RAISE EXCEPTION 'Core revision default is missing or incompatible';
  END IF;
  IF NOT has_sequence_privilege('zubrium_core_runtime', 'engine_data.revision_seq', 'USAGE')
     OR NOT has_sequence_privilege('zubrium_core_runtime', 'engine_data.revision_seq', 'SELECT')
     OR has_sequence_privilege('zubrium_core_runtime', 'engine_data.revision_seq', 'UPDATE') THEN
    RAISE EXCEPTION 'Core revision sequence grants are incompatible';
  END IF;
END $$;

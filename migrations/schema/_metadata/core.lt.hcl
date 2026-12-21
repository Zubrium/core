table "core_schema_migrations" {
  schema = schema.main
  column "version" {
    null = true
    type = text
  }
  column "checksum" {
    null = false
    type = text
  }
  column "schema_fingerprint" {
    null = false
    type = text
  }
  column "applied_at" {
    null = false
    type = text
  }
  column "revision" {
    null = false
    type = text
  }
  primary_key {
    columns = [column.version]
  }
}

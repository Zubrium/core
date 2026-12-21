table "engine_data_records" {
  schema = schema.core
  column "engine_id" {
    null    = false
    type    = varchar(64)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "namespace" {
    null    = false
    type    = varchar(255)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "scope_type" {
    null    = false
    type    = varchar(32)
    charset = "ascii"
    collate = "ascii_bin"
  }
  column "scope_id" {
    null = false
    type = varchar(256)
  }
  column "record_key" {
    null = false
    type = varchar(256)
  }
  column "payload" {
    null = false
    type = longtext
  }
  column "payload_version" {
    null = false
    type = int
  }
  column "index_data" {
    null    = false
    type    = longtext
    default = "{}"
  }
  column "revision" {
    null = false
    type = bigint
  }
  column "expires_at" {
    null = true
    type = datetime(6)
  }
  column "created_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
  column "updated_at" {
    null    = false
    type    = datetime(6)
    default = sql("(current_timestamp(6))")
  }
  primary_key {
    columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.record_key]
  }
  index "records_expiry_idx" {
    columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.expires_at, column.record_key]
  }
  check "engine_data_records_ck_01" {
    expr = "`engine_id` regexp '^[a-z][a-z0-9.-]{0,63}$'"
  }
  check "engine_data_records_ck_02" {
    expr = "json_type(`index_data`) = 'OBJECT'"
  }
  check "engine_data_records_ck_03" {
    expr = "octet_length(`namespace`) <= 255 and `namespace` regexp '^[a-z][a-z0-9_-]{0,63}(/[a-z][a-z0-9_-]{0,63})*$'"
  }
  check "engine_data_records_ck_04" {
    expr = "json_type(`payload`) = 'OBJECT'"
  }
  check "engine_data_records_ck_05" {
    expr = "`payload_version` > 0"
  }
  check "engine_data_records_ck_06" {
    expr = "octet_length(`record_key`) between 1 and 256"
  }
  check "engine_data_records_ck_07" {
    expr = "`revision` > 0"
  }
  check "engine_data_records_ck_08" {
    expr = "octet_length(`scope_id`) between 1 and 256"
  }
  check "engine_data_records_ck_09" {
    expr = "`scope_type` regexp '^[a-z][a-z0-9_-]{0,31}$'"
  }
}

table "engine_data_revision_seq" {
  schema = schema.core
  column "singleton" {
    null = false
    type = int
  }
  column "value" {
    null = false
    type = bigint
  }
  primary_key {
    columns = [column.singleton]
  }
  check "engine_data_revision_seq_ck_01" {
    expr = "`singleton` = 1"
  }
  check "engine_data_revision_seq_ck_02" {
    expr = "`value` >= 0"
  }
}

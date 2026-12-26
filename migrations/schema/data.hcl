table "records" {
  column "engine_id" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(64)"
    }
  }
  column "namespace" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(255)"
    }
  }
  column "scope_type" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      type    = "varchar(32)"
    }
  }
  column "scope_id" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "varchar(256)"
    }
  }
  column "record_key" {
    null = "false"
    postgres {
      type = "text"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "varchar(256)"
    }
  }
  column "payload" {
    null = "false"
    postgres {
      type = "jsonb"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "longtext"
    }
  }
  column "payload_version" {
    null = "false"
    postgres {
      type = "integer"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "int"
    }
  }
  column "index_data" {
    default = "\"{}\""
    null    = "false"
    postgres {
      type = "jsonb"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "longtext"
    }
  }
  column "revision" {
    null = "false"
    postgres {
      type = "bigint"
    }
    sqlite {
      type = "integer"
    }
    mariadb {
      type = "bigint"
    }
  }
  column "expires_at" {
    null = "true"
    postgres {
      type = "timestamptz"
    }
    sqlite {
      type = "text"
    }
    mariadb {
      type = "datetime(6)"
    }
  }
  column "created_at" {
    null = "false"
    postgres {
      default = "sql(\"now()\")"
      type    = "timestamptz"
    }
    sqlite {
      default = "sql(\"core_now()\")"
      type    = "text"
    }
    mariadb {
      default = "sql(\"(current_timestamp(6))\")"
      type    = "datetime(6)"
    }
  }
  column "updated_at" {
    null = "false"
    postgres {
      default = "sql(\"now()\")"
      type    = "timestamptz"
    }
    sqlite {
      default = "sql(\"core_now()\")"
      type    = "text"
    }
    mariadb {
      default = "sql(\"(current_timestamp(6))\")"
      type    = "datetime(6)"
    }
  }
  postgres {
    primary_key {
      columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.record_key]
    }
    index "records_expiry_idx" {
      columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.expires_at, column.record_key]
      where   = "(expires_at IS NOT NULL)"
    }
    index "records_indexes_gin_idx" {
      type = GIN
      on {
        column = column.index_data
        ops    = jsonb_path_ops
      }
    }
    check "records_engine_id_check" {
      expr = "(engine_id ~ '^[a-z][a-z0-9.-]{0,63}$'::text)"
    }
    check "records_index_data_check" {
      expr = "(jsonb_typeof(index_data) = 'object'::text)"
    }
    check "records_namespace_check" {
      expr = "((length(namespace) <= 255) AND (namespace ~ '^[a-z][a-z0-9_-]{0,63}(/[a-z][a-z0-9_-]{0,63})*$'::text))"
    }
    check "records_payload_check" {
      expr = "(jsonb_typeof(payload) = 'object'::text)"
    }
    check "records_payload_version_check" {
      expr = "(payload_version > 0)"
    }
    check "records_record_key_check" {
      expr = "((length(record_key) >= 1) AND (length(record_key) <= 256))"
    }
    check "records_revision_check" {
      expr = "(revision > 0)"
    }
    check "records_scope_id_check" {
      expr = "((length(scope_id) >= 1) AND (length(scope_id) <= 256))"
    }
    check "records_scope_type_check" {
      expr = "(scope_type ~ '^[a-z][a-z0-9_-]{0,31}$'::text)"
    }
  }
  sqlite {
    primary_key {
      columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.record_key]
    }
    index "records_expiry_idx" {
      columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.expires_at, column.record_key]
      where   = "expires_at IS NOT NULL"
    }
    check {
      expr = "(length(engine_id) BETWEEN 1 AND 64 AND substr(engine_id,1,1) GLOB '[a-z]' AND engine_id NOT GLOB '*[^a-z0-9.-]*')"
    }
    check {
      expr = "(length(namespace) BETWEEN 1 AND 255 AND substr(namespace,1,1) GLOB '[a-z]' AND namespace NOT GLOB '*[^a-z0-9_/-]*' AND namespace NOT GLOB '*/[^a-z]*' AND namespace NOT GLOB '*/' AND namespace NOT GLOB '//*')"
    }
    check {
      expr = "(length(scope_type) BETWEEN 1 AND 32 AND substr(scope_type,1,1) GLOB '[a-z]' AND scope_type NOT GLOB '*[^a-z0-9_-]*')"
    }
    check {
      expr = "(length(scope_id) BETWEEN 1 AND 256)"
    }
    check {
      expr = "(length(record_key) BETWEEN 1 AND 256)"
    }
    check {
      expr = "(json_valid(payload) AND json_type(payload)='object')"
    }
    check {
      expr = "(payload_version>0)"
    }
    check {
      expr = "(json_valid(index_data) AND json_type(index_data)='object')"
    }
    check {
      expr = "(revision>0)"
    }
  }
  mariadb {
    primary_key {
      columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.record_key]
    }
    index "records_expiry_idx" {
      columns = [column.engine_id, column.namespace, column.scope_type, column.scope_id, column.expires_at, column.record_key]
    }
    check "data_records_ck_01" {
      expr = "`engine_id` regexp '^[a-z][a-z0-9.-]{0,63}$'"
    }
    check "data_records_ck_02" {
      expr = "json_type(`index_data`) = 'OBJECT'"
    }
    check "data_records_ck_03" {
      expr = "octet_length(`namespace`) <= 255 and `namespace` regexp '^[a-z][a-z0-9_-]{0,63}(/[a-z][a-z0-9_-]{0,63})*$'"
    }
    check "data_records_ck_04" {
      expr = "json_type(`payload`) = 'OBJECT'"
    }
    check "data_records_ck_05" {
      expr = "`payload_version` > 0"
    }
    check "data_records_ck_06" {
      expr = "octet_length(`record_key`) between 1 and 256"
    }
    check "data_records_ck_07" {
      expr = "`revision` > 0"
    }
    check "data_records_ck_08" {
      expr = "octet_length(`scope_id`) between 1 and 256"
    }
    check "data_records_ck_09" {
      expr = "`scope_type` regexp '^[a-z][a-z0-9_-]{0,31}$'"
    }
  }
}
table "revision_seq" {
  column "singleton" {
    sqlite {
      null = "true"
      type = "integer"
    }
    mariadb {
      null = "false"
      type = "int"
    }
  }
  column "value" {
    sqlite {
      null = "false"
      type = "integer"
    }
    mariadb {
      null = "false"
      type = "bigint"
    }
  }
  sqlite {
    primary_key {
      columns = [column.singleton]
    }
    check {
      expr = "(singleton=1)"
    }
    check {
      expr = "(value>=0)"
    }
  }
  mariadb {
    primary_key {
      columns = [column.singleton]
    }
    check "data_revision_seq_ck_01" {
      expr = "`singleton` = 1"
    }
    check "data_revision_seq_ck_02" {
      expr = "`value` >= 0"
    }
  }
}

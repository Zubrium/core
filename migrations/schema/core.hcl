table "schema_migrations" {
  column "version" {
    sqlite {
      null = "true"
      type = "text"
    }
  }
  column "format_id" {
    sqlite {
      null = "false"
      type = "text"
    }
  }
  column "checksum" {
    sqlite {
      null = "false"
      type = "text"
    }
  }
  column "schema_fingerprint" {
    sqlite {
      null = "false"
      type = "text"
    }
  }
  column "applied_at" {
    sqlite {
      null = "false"
      type = "text"
    }
  }
  column "revision" {
    sqlite {
      null = "false"
      type = "text"
    }
  }
  sqlite {
    primary_key {
      columns = [column.version]
    }
  }
}
table "schema_state" {
  column "singleton" {
    mariadb {
      null = "false"
      type = "int"
    }
  }
  column "format_id" {
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      null = "false"
      type = "varchar(64)"
    }
  }
  column "fingerprint" {
    mariadb {
      charset = "\"ascii\""
      collate = "\"ascii_bin\""
      null    = "false"
      type    = "char(64)"
    }
  }
  mariadb {
    primary_key {
      columns = [column.singleton]
    }
    check "core_schema_state_singleton" {
      expr = "singleton = 1"
    }
  }
}

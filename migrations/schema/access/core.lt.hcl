table "access_users" {
  schema = schema.main
  column "id" {
    null = true
    type = text
  }
  column "name" {
    null = false
    type = text
  }
  column "active" {
    null    = false
    type    = integer
    default = 1
  }
  column "can_manage_administrators" {
    null    = false
    type    = integer
    default = 0
  }
  column "access_epoch" {
    null    = false
    type    = integer
    default = 1
  }
  column "created_at" {
    null    = false
    type    = text
    default = sql("core_now()")
  }
  primary_key {
    columns = [column.id]
  }
  check {
    expr = "(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(length(name) BETWEEN 1 AND 200 AND trim(name)=name)"
  }
  check {
    expr = "(active IN (0,1))"
  }
  check {
    expr = "(can_manage_administrators IN (0,1))"
  }
  check {
    expr = "(access_epoch>0)"
  }
}

table "access_bootstrap" {
  schema = schema.main
  column "singleton" {
    null    = true
    type    = integer
    default = 1
  }
  column "user_id" {
    null = false
    type = text
  }
  primary_key {
    columns = [column.singleton]
  }
  foreign_key "0" {
    columns     = [column.user_id]
    ref_columns = [table.access_users.column.id]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  index "sqlite_autoindex_access_bootstrap_1" {
    unique  = true
    columns = [column.user_id]
  }
  check {
    expr = "(singleton=1)"
  }
}

table "access_credentials" {
  schema = schema.main
  column "id" {
    null = true
    type = text
  }
  column "user_id" {
    null = false
    type = text
  }
  column "secret_hash" {
    null = false
    type = blob
  }
  column "expires_at" {
    null = true
    type = text
  }
  column "revoked_at" {
    null = true
    type = text
  }
  column "created_at" {
    null    = false
    type    = text
    default = sql("core_now()")
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "0" {
    columns     = [column.user_id]
    ref_columns = [table.access_users.column.id]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  index "sqlite_autoindex_access_credentials_2" {
    unique  = true
    columns = [column.secret_hash]
  }
  index "credentials_active_user_idx" {
    columns = [column.user_id]
    where   = "revoked_at IS NULL"
  }
  check {
    expr = "(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(length(secret_hash)=32)"
  }
}

table "access_sessions" {
  schema = schema.main
  column "id" {
    null = true
    type = text
  }
  column "credential_id" {
    null = false
    type = text
  }
  column "token_hash" {
    null = false
    type = blob
  }
  column "created_at" {
    null = false
    type = text
  }
  column "last_seen_at" {
    null = false
    type = text
  }
  column "idle_expires_at" {
    null = false
    type = text
  }
  column "absolute_expires_at" {
    null = false
    type = text
  }
  column "revoked_at" {
    null = true
    type = text
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "0" {
    columns     = [column.credential_id]
    ref_columns = [table.access_credentials.column.id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  index "sqlite_autoindex_access_sessions_2" {
    unique  = true
    columns = [column.token_hash]
  }
  index "sessions_credential_idx" {
    columns = [column.credential_id]
  }
  index "sessions_expiry_idx" {
    columns = [column.idle_expires_at, column.absolute_expires_at]
    where   = "revoked_at IS NULL"
  }
  index "sessions_revoked_idx" {
    columns = [column.revoked_at]
    where   = "revoked_at IS NOT NULL"
  }
  check {
    expr = "(length(id)=36 AND length(replace(id,'-',''))=32 AND substr(id,9,1)='-' AND substr(id,14,1)='-' AND substr(id,19,1)='-' AND substr(id,24,1)='-' AND id NOT GLOB '*[^0-9a-f-]*')"
  }
  check {
    expr = "(length(token_hash)=32)"
  }
  check {
    expr = "(created_at<=last_seen_at)"
  }
  check {
    expr = "(last_seen_at<absolute_expires_at)"
  }
  check {
    expr = "(idle_expires_at<=absolute_expires_at)"
  }
  check {
    expr = "(created_at<absolute_expires_at)"
  }
}

table "access_groups" {
  schema = schema.main
  column "group_key" {
    null = true
    type = text
  }
  column "active" {
    null    = false
    type    = integer
    default = 0
  }
  primary_key {
    columns = [column.group_key]
  }
  check {
    expr = "(length(group_key) BETWEEN 1 AND 64 AND substr(group_key,1,1) GLOB '[a-z]' AND group_key NOT GLOB '*[^a-z0-9_-]*')"
  }
  check {
    expr = "(active IN (0,1))"
  }
}

table "access_grants" {
  schema = schema.main
  column "user_id" {
    null = false
    type = text
  }
  column "group_key" {
    null = false
    type = text
  }
  column "access_level" {
    null = false
    type = integer
  }
  primary_key {
    columns = [column.user_id, column.group_key]
  }
  foreign_key "0" {
    columns     = [column.group_key]
    ref_columns = [table.access_groups.column.group_key]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  foreign_key "1" {
    columns     = [column.user_id]
    ref_columns = [table.access_users.column.id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  index "grants_group_lookup_idx" {
    columns = [column.group_key, column.user_id, column.access_level]
  }
  check {
    expr = "(access_level BETWEEN 0 AND 2)"
  }
}

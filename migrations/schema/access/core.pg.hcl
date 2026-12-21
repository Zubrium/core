table "bootstrap" {
  schema = schema.access
  column "singleton" {
    null    = false
    type    = boolean
    default = true
  }
  column "user_id" {
    null = false
    type = uuid
  }
  primary_key {
    columns = [column.singleton]
  }
  foreign_key "bootstrap_user_id_fkey" {
    columns     = [column.user_id]
    ref_columns = [table.users.column.id]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  check "bootstrap_singleton_check" {
    expr = "singleton"
  }
  unique "bootstrap_user_id_key" {
    columns = [column.user_id]
  }
}

table "credentials" {
  schema = schema.access
  column "id" {
    null = false
    type = uuid
  }
  column "user_id" {
    null = false
    type = uuid
  }
  column "secret_hash" {
    null = false
    type = bytea
  }
  column "expires_at" {
    null = true
    type = timestamptz
  }
  column "revoked_at" {
    null = true
    type = timestamptz
  }
  column "created_at" {
    null    = false
    type    = timestamptz
    default = sql("now()")
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "credentials_user_id_fkey" {
    columns     = [column.user_id]
    ref_columns = [table.users.column.id]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  index "credentials_active_user_idx" {
    columns = [column.user_id]
    where   = "(revoked_at IS NULL)"
  }
  check "credentials_secret_hash_check" {
    expr = "(octet_length(secret_hash) = 32)"
  }
  unique "credentials_secret_hash_key" {
    columns = [column.secret_hash]
  }
}

table "grants" {
  schema = schema.access
  column "user_id" {
    null = false
    type = uuid
  }
  column "group_key" {
    null = false
    type = text
  }
  column "access_level" {
    null = false
    type = smallint
  }
  primary_key {
    columns = [column.user_id, column.group_key]
  }
  foreign_key "grants_group_key_fkey" {
    columns     = [column.group_key]
    ref_columns = [table.groups.column.group_key]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  foreign_key "grants_user_id_fkey" {
    columns     = [column.user_id]
    ref_columns = [table.users.column.id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  index "grants_group_lookup_idx" {
    columns = [column.group_key, column.user_id, column.access_level]
  }
  check "grants_access_level_check" {
    expr = "((access_level >= 0) AND (access_level <= 2))"
  }
}

table "groups" {
  schema = schema.access
  column "group_key" {
    null = false
    type = text
  }
  column "active" {
    null    = false
    type    = boolean
    default = false
  }
  primary_key {
    columns = [column.group_key]
  }
  check "groups_group_key_check" {
    expr = "(group_key ~ '^[a-z][a-z0-9_-]{0,63}$'::text)"
  }
}

table "sessions" {
  schema = schema.access
  column "id" {
    null = false
    type = uuid
  }
  column "credential_id" {
    null = false
    type = uuid
  }
  column "token_hash" {
    null = false
    type = bytea
  }
  column "created_at" {
    null = false
    type = timestamptz
  }
  column "last_seen_at" {
    null = false
    type = timestamptz
  }
  column "idle_expires_at" {
    null = false
    type = timestamptz
  }
  column "absolute_expires_at" {
    null = false
    type = timestamptz
  }
  column "revoked_at" {
    null = true
    type = timestamptz
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "sessions_credential_id_fkey" {
    columns     = [column.credential_id]
    ref_columns = [table.credentials.column.id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  index "sessions_credential_idx" {
    columns = [column.credential_id]
  }
  index "sessions_expiry_idx" {
    columns = [column.idle_expires_at, column.absolute_expires_at]
    where   = "(revoked_at IS NULL)"
  }
  index "sessions_revoked_idx" {
    columns = [column.revoked_at]
    where   = "(revoked_at IS NOT NULL)"
  }
  check "sessions_check" {
    expr = "(created_at <= last_seen_at)"
  }
  check "sessions_check1" {
    expr = "(last_seen_at < absolute_expires_at)"
  }
  check "sessions_check2" {
    expr = "(idle_expires_at <= absolute_expires_at)"
  }
  check "sessions_check3" {
    expr = "(created_at < absolute_expires_at)"
  }
  check "sessions_token_hash_check" {
    expr = "(octet_length(token_hash) = 32)"
  }
  unique "sessions_token_hash_key" {
    columns = [column.token_hash]
  }
}

table "users" {
  schema = schema.access
  column "id" {
    null = false
    type = uuid
  }
  column "name" {
    null = false
    type = text
  }
  column "active" {
    null    = false
    type    = boolean
    default = true
  }
  column "can_manage_administrators" {
    null    = false
    type    = boolean
    default = false
  }
  column "access_epoch" {
    null    = false
    type    = bigint
    default = 1
  }
  column "created_at" {
    null    = false
    type    = timestamptz
    default = sql("now()")
  }
  primary_key {
    columns = [column.id]
  }
  check "users_access_epoch_check" {
    expr = "(access_epoch > 0)"
  }
  check "users_name_check" {
    expr = "(((length(name) >= 1) AND (length(name) <= 200)) AND (btrim(name) = name))"
  }
}

schema "access" {
}

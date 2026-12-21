table "memberships" {
  schema = schema.files
  column "object_id" {
    null = false
    type = uuid
  }
  column "group_key" {
    null = false
    type = text
  }
  primary_key {
    columns = [column.object_id, column.group_key]
  }
  foreign_key "memberships_group_key_fkey" {
    columns     = [column.group_key]
    ref_columns = [table.groups.column.group_key]
    on_update   = NO_ACTION
    on_delete   = NO_ACTION
  }
  foreign_key "memberships_object_id_fkey" {
    columns     = [column.object_id]
    ref_columns = [table.objects.column.id]
    on_update   = NO_ACTION
    on_delete   = CASCADE
  }
  index "memberships_group_cursor_idx" {
    columns = [column.group_key, column.object_id]
  }
}

table "objects" {
  schema = schema.files
  column "id" {
    null = false
    type = uuid
  }
  column "object_key" {
    null = false
    type = uuid
  }
  column "metadata" {
    null = false
    type = jsonb
  }
  column "content_type" {
    null = false
    type = text
  }
  column "size_bytes" {
    null = false
    type = bigint
  }
  column "sha256" {
    null = true
    type = bytea
  }
  column "revision" {
    null    = false
    type    = bigint
    default = 1
  }
  column "state" {
    null = false
    type = text
  }
  column "updated_at" {
    null    = false
    type    = timestamptz
    default = sql("now()")
  }
  primary_key {
    columns = [column.id]
  }
  index "objects_metadata_idx" {
    type = GIN
    on {
      column = column.metadata
      ops    = jsonb_path_ops
    }
  }
  index "objects_pending_idx" {
    columns = [column.updated_at, column.id]
    where   = "(state = ANY (ARRAY['pending'::text, 'deleting'::text, 'failed'::text]))"
  }
  index "objects_ready_cursor_idx" {
    columns = [column.id]
    where   = "(state = 'ready'::text)"
  }
  check "objects_check" {
    expr = "((state <> 'ready'::text) OR (sha256 IS NOT NULL))"
  }
  check "objects_content_type_check" {
    expr = "((length(content_type) >= 3) AND (length(content_type) <= 255))"
  }
  check "objects_metadata_check" {
    expr = "(jsonb_typeof(metadata) = 'object'::text)"
  }
  check "objects_revision_check" {
    expr = "(revision > 0)"
  }
  check "objects_sha256_check" {
    expr = "((sha256 IS NULL) OR (octet_length(sha256) = 32))"
  }
  check "objects_size_bytes_check" {
    expr = "(size_bytes >= 0)"
  }
  check "objects_state_check" {
    expr = "(state = ANY (ARRAY['pending'::text, 'ready'::text, 'deleting'::text, 'failed'::text]))"
  }
  unique "objects_object_key_key" {
    columns = [column.object_key]
  }
}

schema "files" {
}

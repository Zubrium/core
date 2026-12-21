env "postgres" {
  url = getenv("ZUBRIUM_CORE_MIGRATION_DATABASE_URL")
  migration { dir = "file://history/postgres" }
}
env "sqlite" {
  url = getenv("ZUBRIUM_CORE_MIGRATION_DATABASE_URL")
  migration { dir = "file://history/sqlite" }
}
env "mariadb" {
  url = getenv("ZUBRIUM_CORE_MIGRATION_DATABASE_URL")
  migration { dir = "file://history/mariadb" }
}

data "hcl_schema" "postgres" {
  paths = fileset("schema/*/*.pg.hcl")
}
data "hcl_schema" "sqlite" {
  paths = fileset("schema/*/*.lt.hcl")
}
data "hcl_schema" "mariadb" {
  paths = fileset("schema/*/*.ma.hcl")
}
env "schema_postgres" {
  src = data.hcl_schema.postgres.url
  dev = getenv("ZUBRIUM_CORE_ATLAS_DEV_URL")
  migration { dir = "file://history/postgres" }
}
env "schema_sqlite" {
  src = data.hcl_schema.sqlite.url
  dev = "sqlite://dev?mode=memory"
  migration { dir = "file://history/sqlite" }
}
env "schema_mariadb" {
  src = data.hcl_schema.mariadb.url
  dev = getenv("ZUBRIUM_CORE_ATLAS_DEV_URL")
  migration { dir = "file://history/mariadb" }
}

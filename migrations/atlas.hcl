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

# The schema URL points to a temporary output of docs/tools/schema-projector.
env "schema_postgres" {
  src = getenv("ZUBRIUM_CORE_ATLAS_SCHEMA_URL")
  dev = getenv("ZUBRIUM_CORE_ATLAS_DEV_URL")
  migration { dir = "file://history/postgres" }
}
env "schema_sqlite" {
  src = getenv("ZUBRIUM_CORE_ATLAS_SCHEMA_URL")
  dev = "sqlite://dev?mode=memory"
  migration { dir = "file://history/sqlite" }
}
env "schema_mariadb" {
  src = getenv("ZUBRIUM_CORE_ATLAS_SCHEMA_URL")
  dev = getenv("ZUBRIUM_CORE_ATLAS_DEV_URL")
  migration { dir = "file://history/mariadb" }
}

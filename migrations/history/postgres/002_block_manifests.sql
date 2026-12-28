-- Create "block_manifests" table
CREATE TABLE "files"."block_manifests" ("object_id" uuid NOT NULL, "block_bytes" integer NOT NULL, "hashes" bytea NOT NULL, PRIMARY KEY ("object_id"), CONSTRAINT "block_manifests_object_fkey" FOREIGN KEY ("object_id") REFERENCES "files"."objects" ("id") ON UPDATE NO ACTION ON DELETE CASCADE, CONSTRAINT "block_manifests_size" CHECK (((block_bytes >= 1) AND (block_bytes <= 4194304)) AND ((octet_length(hashes) % 32) = 0) AND (octet_length(hashes) <= 33554432)));

GRANT SELECT, INSERT, UPDATE, DELETE ON files.block_manifests TO zubrium_core_runtime;

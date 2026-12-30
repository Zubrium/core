## Decision

Initialize on the external filesystem, cold-copy to the internal filesystem,
verify synchronous streaming, stop the owned primary and promote the standby.
Run concurrent stable-key writes through the Core following pool. Restrict
cleanup to marked run directories and verified PostgreSQL processes.

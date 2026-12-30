## Decision

Start the system and first shard, fail the next open, acquire each previous
lock independently, then restart with a valid second shard.

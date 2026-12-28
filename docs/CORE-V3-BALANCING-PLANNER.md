# Balancing planner

The planner evaluates synchronized, bounded-age measurement windows for requests, CPU, memory, stored bytes, disk I/O, latency, lock waits and queues. Each metric identifies its physical resource, so moving between two SQLite files on the same disk does not reduce disk pressure. A proposal requires sustained pressure, a minimum predicted reduction of global peak utilization, and an expired partition cooldown.

Measurements and capacities must use matching units. Shared-resource samples report each shard's contribution. Missing or misaligned samples produce no proposal. The planner does not perform migrations or establish that a predicted improvement occurred. A controller must revalidate placement and resource policy before starting a durable migration and measure its outcome before further moves. No automatic controller is enabled by this package.

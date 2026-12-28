# Core execution profiles

Set `RuntimeConfig.ExecutionProfile` explicitly. The host owns its HTTP listeners
and product handlers and must start them only for the corresponding profile.
All processes sharing a server database must use the same Coordinator contract
fingerprint and compatible storage settings. SQLite remains single-process owned.

| Profile | Host gateway | Product task pools | Core maintenance pools | Core periodic maintenance |
|---|---|---|---|---|
| `Full` | yes | yes | yes | yes |
| `Gateway` | yes | no | no | no |
| `Worker` | no | yes | no | no |
| `Maintenance` | no | no | yes | yes |

A gateway can enqueue declared work without running its handlers. Core does not
own the host's HTTP listener and cannot disable it. Cache invalidation remains
active in every profile. Gateway cache warmup is enabled for Full and Gateway.
File repair and partition migration are Core maintenance pools.

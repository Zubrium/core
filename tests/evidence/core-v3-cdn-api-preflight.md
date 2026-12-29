# CDN API preflight

Read-only comparison of CDN `f0cec11` (dev_v2, Core v2.0.1) against Core
`f812cc1` (v3 candidate). The CDN checkout was not modified.

The scan found 130 referenced package-level symbols. 119 have matching
normalized descriptions and 11 differ. This is a source-level preflight,
including Go test files. Matching descriptions do not establish behavioral
compatibility or successful compilation. The comparison can include changes
to private fields and does not resolve selectors on runtime values. Full
compilation and product acceptance remain required after an accepted RC.

Run from the Core root with paths to the two checkouts.

```sh
go run tests/tools/cdn-api-preflight.go -cdn "$CDN" -core "$CORE"
go run tests/tools/cdn-api-preflight.go -cdn "$CDN" -core "$CORE" -details WorkflowStartRequest
```

The second command prints the old and new descriptions to stderr.

## Migration focus

- `DatabaseConfig` and `RuntimeConfig` have new resilience, primary discovery
  and configuration requirements. Wire explicit policies in the composition.
- `ModuleDataNamespace` and `ModuleDataStore` expose new capabilities.
  Review namespace policies and the bus adapter before enabling them.
- `CoordinatorRuntimeConfig`, `WorkflowClient` and
  `WorkflowStartRequest` change the workflow integration surface. The request
  now includes freshness and scheduling fields.
- `Task`, `TaskChild` and `TaskOutcome` include cleanup or continuation
  state. Check executor behavior and status mapping.
- `Runtime` exposes resource and sharding capabilities. Configure Admin
  permissions and test partial outages during the RC integration.

## Referenced symbols

| Symbol | Classification | References | First location |
|---|---|---:|---|
| presentation.AccessLevel | unchanged | 34 | main/internal/composition/admin_core_adapter.go:139 |
| presentation.AccessLevelNone | unchanged | 6 | tests/go/main/internal/composition/components_test.go:35 |
| presentation.AccessLevelRead | unchanged | 36 | main/internal/composition/core_access_adapter.go:44 |
| presentation.AccessLevelWrite | unchanged | 41 | main/internal/composition/components.go:93 |
| presentation.ActivatableComponent | unchanged | 1 | main/internal/composition/content_component.go:191 |
| presentation.BackupSQLiteDatabase | unchanged | 1 | main/internal/command/run.go:245 |
| presentation.BuildPlan | unchanged | 37 | main/internal/buildprofile/build_profile.go:33 |
| presentation.CacheConfig | unchanged | 1 | main/internal/config/config.go:1112 |
| presentation.CacheKey | unchanged | 5 | main/internal/config/config.go:1265 |
| presentation.CacheLabel | unchanged | 4 | main/internal/composition/components.go:40 |
| presentation.CacheMode | unchanged | 1 | main/internal/config/config.go:1114 |
| presentation.CacheModeOff | unchanged | 1 | main/internal/composition/router_cache_warmup.go:69 |
| presentation.CacheModeStrict | unchanged | 1 | main/internal/composition/router_component.go:166 |
| presentation.CacheObserver | unchanged | 3 | main/internal/composition/components.go:38 |
| presentation.CachePrincipalAction | unchanged | 5 | main/internal/config/config.go:445 |
| presentation.CacheRetry | unchanged | 1 | main/internal/config/config.go:1120 |
| presentation.CacheSources | unchanged | 1 | main/internal/config/config.go:1121 |
| presentation.CacheStoreConfig | unchanged | 1 | main/internal/config/config.go:1095 |
| presentation.CacheTargets | unchanged | 1 | main/internal/config/config.go:1124 |
| presentation.CacheTier | unchanged | 4 | main/internal/config/config.go:443 |
| presentation.CacheTierRequired | unchanged | 1 | tests/go/main/internal/composition/cache_warmup_test.go:27 |
| presentation.ComponentApplication | unchanged | 2 | main/internal/command/run.go:19 |
| presentation.Compose | unchanged | 1 | main/internal/command/run.go:142 |
| presentation.CoordinatorRuntimeConfig | changed | 7 | main/internal/composition/components.go:197 |
| presentation.CreatedSession | unchanged | 3 | tests/go/main/internal/devfixtures/fixtures_test.go:30 |
| presentation.DatabaseConfig | changed | 6 | main/internal/command/run.go:237 |
| presentation.DatabaseTypePostgres | unchanged | 2 | tests/go/main/cmd/zubrium/website_disposable_fixture_test.go:152 |
| presentation.DatabaseTypeSQLite | unchanged | 4 | main/internal/command/run.go:228 |
| presentation.ErrChecksumMismatch | unchanged | 1 | main/internal/composition/core_file_adapter.go:162 |
| presentation.ErrComponentPlanInvalid | unchanged | 3 | main/internal/buildprofile/build_profile.go:213 |
| presentation.ErrComponentUnavailable | unchanged | 15 | main/internal/composition/components.go:1091 |
| presentation.ErrCoordinatorConflict | unchanged | 1 | main/internal/composition/admin_core_adapter.go:419 |
| presentation.ErrCoordinatorInputInvalid | unchanged | 3 | main/internal/composition/admin_core_adapter.go:417 |
| presentation.ErrCoordinatorNotReady | unchanged | 2 | main/internal/composition/admin_core_adapter.go:425 |
| presentation.ErrCoordinatorStale | unchanged | 1 | main/internal/composition/admin_core_adapter.go:421 |
| presentation.ErrDuplicate | unchanged | 1 | tests/go/main/internal/composition/profile_registry_test.go:54 |
| presentation.ErrFileNotFound | unchanged | 2 | main/internal/composition/core_file_adapter.go:156 |
| presentation.ErrFileSetConflict | unchanged | 2 | main/internal/composition/admin_core_adapter.go:406 |
| presentation.ErrForbidden | unchanged | 5 | main/internal/composition/core_access_adapter.go:62 |
| presentation.ErrInvalid | unchanged | 7 | main/internal/composition/profile_core_generated.go:15 |
| presentation.ErrManagerInvariant | unchanged | 1 | main/internal/composition/admin_core_adapter.go:402 |
| presentation.ErrModuleDataConflict | unchanged | 3 | main/internal/composition/admin_core_adapter.go:404 |
| presentation.ErrModuleDataInvalid | unchanged | 2 | main/internal/composition/module_data_bus.go:161 |
| presentation.ErrModuleDataLimitExceeded | unchanged | 2 | main/internal/composition/module_data_bus.go:163 |
| presentation.ErrModuleDataNotFound | unchanged | 2 | main/internal/composition/module_data_bus.go:157 |
| presentation.ErrModuleDataUnavailable | unchanged | 2 | main/internal/composition/module_data_bus.go:165 |
| presentation.ErrRequestConflict | unchanged | 1 | main/internal/composition/core_file_adapter.go:164 |
| presentation.ErrRequestDeleted | unchanged | 1 | main/internal/composition/core_file_adapter.go:166 |
| presentation.ErrRevisionConflict | unchanged | 1 | main/internal/composition/core_file_adapter.go:158 |
| presentation.ErrTaskMissing | unchanged | 2 | main/internal/composition/admin_core_adapter.go:423 |
| presentation.ErrTaskNotOwned | unchanged | 1 | main/internal/composition/workflow_operations.go:129 |
| presentation.ErrUnauthorized | unchanged | 2 | main/internal/composition/core_access_adapter.go:60 |
| presentation.ErrUnavailable | unchanged | 2 | main/internal/composition/workflow_operations.go:131 |
| presentation.ErrUploadInProgress | unchanged | 1 | main/internal/composition/core_file_adapter.go:168 |
| presentation.File | unchanged | 7 | main/internal/composition/core_file_adapter.go:137 |
| presentation.FileSet | unchanged | 2 | main/internal/composition/core_file_adapter.go:146 |
| presentation.FilesCapability | unchanged | 36 | main/internal/composition/core_file_adapter.go:13 |
| presentation.GroupAuthorizationCapability | unchanged | 3 | main/internal/devfixtures/fixtures.go:42 |
| presentation.IdentityCapability | unchanged | 3 | main/internal/devfixtures/fixtures.go:40 |
| presentation.ManagedComponent | unchanged | 32 | main/internal/composition/components.go:889 |
| presentation.MaxS3PutObjectBytes | unchanged | 3 | main/internal/config/config.go:735 |
| presentation.MinRuntimeDatabaseConnections | unchanged | 1 | main/internal/config/config.go:743 |
| presentation.ModuleDataDescriptor | unchanged | 4 | main/internal/composition/module_data_bus.go:20 |
| presentation.ModuleDataKey | unchanged | 3 | main/internal/composition/module_data_bus.go:178 |
| presentation.ModuleDataLimits | unchanged | 8 | main/internal/composition/publication_delivery_test.go:205 |
| presentation.ModuleDataMutation | unchanged | 2 | main/internal/composition/module_data_bus.go:110 |
| presentation.ModuleDataNamespace | changed | 6 | main/internal/composition/module_data_bus.go:20 |
| presentation.ModuleDataPersistent | unchanged | 1 | main/internal/composition/module_data_bus.go:27 |
| presentation.ModuleDataRecord | unchanged | 4 | main/internal/composition/module_data_bus.go:194 |
| presentation.ModuleDataSelector | unchanged | 2 | main/internal/composition/module_data_bus.go:126 |
| presentation.ModuleDataStorageMode | unchanged | 2 | tests/go/main/cmd/zubrium/website_acceptance_bus_test.go:19 |
| presentation.ModuleDataStore | changed | 2 | main/internal/composition/module_data_bus.go:80 |
| presentation.ModuleDataValue | unchanged | 2 | main/internal/composition/module_data_bus.go:182 |
| presentation.NewRegistry | unchanged | 6 | main/internal/composition/components.go:136 |
| presentation.NewRuntimeRegistry | unchanged | 1 | main/internal/composition/components.go:885 |
| presentation.NewTaskFailure | unchanged | 3 | main/internal/composition/task_executor.go:108 |
| presentation.ObjectStoreConfig | unchanged | 6 | main/internal/command/run.go:241 |
| presentation.OperationRef | unchanged | 10 | main/internal/composition/publication_workflow_full_test.go:94 |
| presentation.PersistentModuleDataRevision | unchanged | 5 | main/internal/composition/module_data_bus.go:93 |
| presentation.Principal | unchanged | 7 | main/internal/composition/core_access_adapter.go:51 |
| presentation.RecoverBootstrap | unchanged | 1 | main/internal/command/run.go:104 |
| presentation.Registry | unchanged | 2 | main/internal/composition/profile_registry.go:13 |
| presentation.ResourceConfig | unchanged | 3 | main/internal/config/config.go:1143 |
| presentation.ResourceLane | unchanged | 8 | main/internal/config/config.go:1630 |
| presentation.RestoreSQLiteDatabase | unchanged | 1 | main/internal/command/run.go:247 |
| presentation.Runtime | changed | 31 | main/internal/composition/components.go:64 |
| presentation.RuntimeComponent | unchanged | 27 | main/internal/composition/components.go:887 |
| presentation.RuntimeConfig | changed | 11 | main/internal/composition/publication_delivery_test.go:205 |
| presentation.RuntimeRegistry | unchanged | 2 | main/internal/composition/application.go:14 |
| presentation.S3Config | unchanged | 3 | main/internal/config/config.go:1134 |
| presentation.SelectorField | unchanged | 6 | main/internal/composition/module_data_bus.go:27 |
| presentation.SelectorOperator | unchanged | 1 | main/internal/composition/module_data_bus.go:128 |
| presentation.SelectorType | unchanged | 3 | main/internal/composition/module_data_bus.go:29 |
| presentation.Session | unchanged | 56 | main/internal/composition/admin_core_adapter.go:123 |
| presentation.SessionCapability | unchanged | 3 | main/internal/devfixtures/fixtures.go:41 |
| presentation.SessionMode | unchanged | 1 | tests/go/main/internal/devfixtures/fixtures_test.go:30 |
| presentation.SessionPersistent | unchanged | 3 | main/internal/composition/admin_core_adapter.go:253 |
| presentation.Start | unchanged | 16 | main/internal/composition/components.go:156 |
| presentation.Task | changed | 9 | main/internal/composition/publication_workflow_full_test.go:93 |
| presentation.TaskChild | changed | 2 | main/internal/composition/task_executor.go:134 |
| presentation.TaskCursor | unchanged | 4 | main/internal/composition/admin_core_adapter.go:362 |
| presentation.TaskFailure | unchanged | 4 | main/internal/composition/publication_workflow_full_test.go:101 |
| presentation.TaskKindOperation | unchanged | 8 | main/internal/composition/publication_workflow_full_test.go:93 |
| presentation.TaskOutcome | changed | 10 | main/internal/composition/task_executor.go:101 |
| presentation.TaskPoolConfig | unchanged | 6 | main/internal/composition/task_executor.go:80 |
| presentation.TelemetryCancelled | unchanged | 1 | main/internal/composition/core_telemetry.go:37 |
| presentation.TelemetryCoordinatorAcknowledgementUnconfirmed | unchanged | 1 | main/internal/composition/core_telemetry.go:52 |
| presentation.TelemetryCoordinatorFatal | unchanged | 1 | main/internal/composition/core_telemetry.go:50 |
| presentation.TelemetryCoordinatorStart | unchanged | 1 | main/internal/composition/core_telemetry.go:25 |
| presentation.TelemetryEvent | unchanged | 1 | main/internal/composition/core_telemetry.go:48 |
| presentation.TelemetryObserver | unchanged | 2 | main/internal/composition/components.go:63 |
| presentation.TelemetryOperation | unchanged | 3 | main/internal/composition/core_telemetry.go:17 |
| presentation.TelemetryOutcome | unchanged | 4 | main/internal/composition/core_telemetry.go:31 |
| presentation.TelemetryOverloaded | unchanged | 1 | main/internal/composition/core_telemetry.go:35 |
| presentation.TelemetryResourceBackground | unchanged | 1 | main/internal/composition/core_telemetry.go:23 |
| presentation.TelemetryResourceCritical | unchanged | 1 | main/internal/composition/core_telemetry.go:19 |
| presentation.TelemetryResourceInteractive | unchanged | 1 | main/internal/composition/core_telemetry.go:21 |
| presentation.TelemetrySpan | unchanged | 1 | main/internal/composition/core_telemetry.go:66 |
| presentation.TelemetrySuccess | unchanged | 2 | main/internal/composition/core_telemetry.go:33 |
| presentation.ValidAccessGroupKey | unchanged | 6 | main/internal/composition/components.go:89 |
| presentation.ValidModuleDataLimits | unchanged | 1 | main/internal/config/config.go:737 |
| presentation.ValidateDatabaseURLs | unchanged | 2 | main/internal/config/config.go:971 |
| presentation.ValidateMariaDBURLs | unchanged | 1 | main/internal/config/config.go:973 |
| presentation.WorkflowClient | changed | 6 | main/internal/composition/workflow_operations.go:27 |
| presentation.WorkflowControl | unchanged | 3 | main/internal/composition/admin_core_adapter.go:320 |
| presentation.WorkflowCursor | unchanged | 1 | main/internal/composition/admin_core_adapter.go:338 |
| presentation.WorkflowDetailFilter | unchanged | 6 | main/internal/composition/admin_core_adapter.go:360 |
| presentation.WorkflowListFilter | unchanged | 1 | main/internal/composition/admin_core_adapter.go:336 |
| presentation.WorkflowReceipt | unchanged | 5 | tests/go/main/cmd/zubrium/content_publication_restart_acceptance_test.go:29 |
| presentation.WorkflowStartRequest | changed | 4 | main/internal/composition/workflow_operations.go:44 |

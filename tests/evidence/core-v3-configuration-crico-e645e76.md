# Configuration control plane with released Crico

Core runtime c04bf15 (subsequent commits through 0ad24de change tests,
evidence and QA workflows only). Crico CLI release cli/v0.1.3, source e645e76.
[Crico CI](https://github.com/Zubrium/crico/actions/runs/53307263624)
and [release](https://github.com/Zubrium/crico/releases/tag/cli/v0.1.3)
were verified separately.

Built the CLI from the clean release checkout, then ran:

```sh
CORE_TEST_CRICO_BINARY=<absolute-release-binary> python3 tests/run.py e2e \
  --package ./presentation/lib/handlers \
  --run '^TestConfigurationControlPlaneSQLite$' --verbose
```

Result: exit 0, 1/1 parent and 1/1 Crico subtest passed. The test exercised
mTLS, describe, plan, dependent apply and replay against a disposable SQLite
and FS runtime on an ephemeral loopback listener. It checked the product
effects and secret redaction. The unique test root, binary and temporary
directory were removed and their absence verified. This is a local integration
check, not the CDN product acceptance or a load test.

The canonical [configuration contract](../../openspec/specs/configuration-control-plane/spec.md)
was synchronized and the completed change archived. Strict OpenSpec validation:
16/16 passed. Earlier Core contract and workload evidence is in
[the preceding report](core-v3-capacity-configuration-c0883db.md).

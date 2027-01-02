#!/usr/bin/env python3
"""Compare a tagged baseline with this checkout at the same offered rate.

Each sample owns a fresh database and object store through real-matrix.py.
A suspected regression is repeated with three new pairs before failing.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / 'tests/load' / (name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def build(source, destination, module_path):
    overlay = load('compare-instrumented').overlay(source, destination.with_suffix('.overlay'))
    env = {**os.environ, 'GOWORK': 'off'}
    subprocess.run(['go', 'build', '-tags=core_load_harness,core_test_sources', '-overlay', str(overlay),
                    '-o', str(destination), './tests/load/compare-fixed'], cwd=source, env=env, check=True)
    subprocess.run(['go', 'build', '-o', str(module_path), './cmd/core-db-init'], cwd=source, env=env, check=True)


def evaluate(pairs):
    medians = {version: {metric: statistics.median(row[metric] for row in rows)
                         for metric in ('rps', 'p95_ms', 'p99_ms')}
               for version, rows in pairs.items()}
    old, new = medians['old'], medians['new']
    if any(v <= 0 for v in old.values()):
        raise ValueError('baseline has zero measurement')
    ratios = {key: new[key] / old[key] for key in old}
    regressions = [key for key, ratio in ratios.items() if (ratio < .95 if key == 'rps' else ratio > 1.05)]
    return {'medians': medians, 'new_over_old': ratios, 'regressions': regressions}



def classify_round(samples, gates):
    """Keep saturated observations, but never use them to approve a comparison."""
    if set(samples) != {'old', 'new'} or any(len(rows) != 3 for rows in samples.values()):
        raise ValueError('comparison requires three samples per version')
    if set(gates) != {'old', 'new'} or any(len(rows) != 3 for rows in gates.values()):
        raise ValueError('comparison requires a gate for each sample')
    valid = all(gate['passed'] for rows in gates.values() for gate in rows)
    if not valid:
        return {'valid': False, 'gates': gates, 'regressions': []}
    return {**evaluate(samples), 'valid': True, 'gates': gates}


def decision(rounds):
    if not rounds:
        return 'repeat'
    latest = rounds[-1]
    if latest['valid'] and not latest['regressions']:
        return 'pass'
    if len(rounds) < 2:
        return 'repeat'
    previous = rounds[-2]
    if previous['valid'] and latest['valid']:
        if set(previous['regressions']) & set(latest['regressions']):
            return 'confirmed_regression'
    return 'inconclusive'


def prepare_baseline(tmp, base_sha, baseline_v3=False):
    baseline = tmp / 'baseline'; baseline.mkdir()
    archive = tmp / 'baseline.tar'
    with archive.open('wb') as out:
        subprocess.run(['git', 'archive', base_sha], cwd=ROOT, stdout=out, check=True)
    subprocess.run(['tar', '-xf', str(archive), '-C', str(baseline)], check=True)
    harness = Path('tests/load/compare-fixed/main.go')
    # Use the same harness for both revisions, changing only the module path.
    # The fixture and implementation remain those of each respective revision.
    expected = (ROOT / harness).read_text()
    if not baseline_v3:
        expected = expected.replace('github.com/Zubrium/core/v3/', 'github.com/Zubrium/core/v2/')
    if not (baseline / harness).is_file():
        raise ValueError('baseline has no comparison harness')
    (baseline / harness).write_text(expected)
    shutil.copytree(ROOT / 'tests/load/telemetry', baseline / 'tests/load/telemetry', dirs_exist_ok=True)
    return baseline


def configure_baseline(source):
    """Apply the same explicit slot and SQL pool budgets to the v2 fixture.

    V2 has no separate pinned-connection lane. That architectural difference
    remains part of the comparison.
    """
    path = source / 'tests/load/fixture/fixture.go'
    text = path.read_text()
    anchor = '\tcfg := core.RuntimeConfig{'
    if text.count(anchor) != 1 or text.count('MaxConnections: 8}') != 1 or text.count('MaxConnections: 12,') != 2:
        raise ValueError('unexpected v2 fixture budget anchors')
    text = text.replace('"os"', '"os"\n "strconv"', 1)
    text = text.replace(anchor, '''\tbudget := func(name string) int {
        n, err := strconv.Atoi(os.Getenv(name))
        if err != nil || n < 1 { panic("explicit comparison budget required") }
        return n
    }
    slots, connections := budget("CORE_LOAD_RESOURCE_SLOTS"), budget("CORE_LOAD_DB_CONNECTIONS")
''' + anchor, 1)
    lines = text.splitlines(keepends=True)
    indexes = [i for i, line in enumerate(lines) if 'Resources: ' in line and 'core.ResourceConfig{' in line]
    if len(indexes) != 1:
        raise ValueError('unexpected v2 resource configuration')
    i = indexes[0]
    lines[i] = lines[i].replace('Total: 3', 'Total: slots').replace('MaxConcurrent: 3', 'MaxConcurrent: slots').replace('MaxConcurrent: 2', 'MaxConcurrent: slots - 1')
    text = ''.join(lines).replace('MaxConnections: 8}', 'MaxConnections: int32(connections)}')
    text = text.replace('MaxConnections: 12,', 'MaxConnections: int32(connections),')
    path.write_text(text)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--backend', required=True, choices=('sqlite-fs', 'sqlite-minio', 'postgres-fs', 'postgres-minio', 'mariadb-fs', 'mariadb-minio'))
    parser.add_argument('--rps', required=True, type=int)
    parser.add_argument('--seconds', required=True, type=int)
    parser.add_argument('--atlas', type=Path, help='Pinned Atlas binary for server databases')
    parser.add_argument('--jmeter', required=True, type=Path)
    parser.add_argument('--minio-binary', type=Path, help='MinIO binary for S3-compatible storage')
    parser.add_argument('--report-root', required=True, type=Path)
    parser.add_argument('--baseline', default='v2.0.1')
    parser.add_argument('--baseline-v3', action='store_true', help='Compare two v3 revisions with identical budgets')
    parser.add_argument('--resource-slots', type=int, default=3)
    parser.add_argument('--db-connections', type=int, default=12)
    parser.add_argument('--pinned-connections', type=int, default=2)
    args = parser.parse_args()
    for needed, path, name in ((not args.backend.startswith('sqlite-'), args.atlas, 'Atlas'),
                               (args.backend.endswith('-minio'), args.minio_binary, 'MinIO')):
        if needed and (path is None or not path.is_file() or not os.access(path, os.X_OK)):
            parser.error(f'{name} executable required for this backend')
    if not (1 <= args.rps <= 10000 and 1 <= args.seconds <= 3600):
        parser.error('RPS and duration must be positive and within limits')
    if not (3 <= args.resource_slots and 1 <= args.pinned_connections <= args.resource_slots and
            args.resource_slots + args.pinned_connections + 1 <= args.db_connections <= 256):
        parser.error('invalid resource or database connection budget')
    if not args.baseline_v3 and args.pinned_connections != 2:
        parser.error('v2 has no configurable pinned lane; use the standard comparison budget')
    report = args.report_root.resolve()
    report.mkdir(mode=0o700, parents=True, exist_ok=False)
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    base_sha = subprocess.check_output(['git', 'rev-parse', '--verify', '--end-of-options', args.baseline + '^{commit}'], cwd=ROOT, text=True).strip()
    if args.baseline_v3 and (len(args.baseline) != 40 or args.baseline != base_sha):
        parser.error('v3 baseline must be a full immutable commit SHA')
    summary = {'sha': sha, 'baseline': base_sha, 'backend': args.backend, 'target_rps': args.rps,
               'baseline_v3': args.baseline_v3, 'seconds': args.seconds, 'samples_per_version': 3, 'host': platform.platform(),
               'resource_slots': args.resource_slots, 'db_connections': args.db_connections,
               'pinned_connections': args.pinned_connections,
               'logical_cpus': os.cpu_count(), 'operation': 'mixed.json deterministic sequence', 'rounds': []}
    def save():
        (report / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    save()
    with tempfile.TemporaryDirectory(prefix='core-compare-build-') as tmp:
        tmp = Path(tmp)
        baseline = prepare_baseline(tmp, base_sha, args.baseline_v3)
        if args.baseline_v3:
            if (baseline / 'go.mod').read_text().splitlines()[0] != (ROOT / 'go.mod').read_text().splitlines()[0]:
                parser.error('v3 baseline must use the current module path')
        else:
            configure_baseline(baseline)
        binaries = {}
        for version, source in (('old', baseline), ('new', ROOT)):
            binary, init = tmp / (version + '-bench'), tmp / (version + '-init')
            build(source, binary, init)
            binaries[version] = (binary, init)
        for round_number in (1, 2):
            samples = {'old': [], 'new': []}
            gates = {'old': [], 'new': []}
            for index in range(3):
                order = ('old', 'new') if index % 2 == 0 else ('new', 'old')
                for version in order:
                    binary, init = binaries[version]
                    sample = report / f'round-{round_number}-{index + 1}-{version}'
                    cmd = ['python3', str(ROOT / 'tests/load/real-matrix.py'), '--profile', 'compare',
                           '--backend', args.backend, '--jmeter', str(args.jmeter.resolve()), '--report-root', str(sample),
                           '--compare-binary', str(binary), '--compare-init', str(init),
                           '--compare-rps', str(args.rps), '--compare-seconds', str(args.seconds), '--compare-observe',
                           '--resource-slots', str(args.resource_slots), '--db-connections', str(args.db_connections)]
                    if args.atlas is not None:
                        cmd += ['--atlas', str(args.atlas.resolve())]
                    if args.minio_binary is not None:
                        cmd += ['--minio-binary', str(args.minio_binary.resolve())]
                    cmd += ['--pinned-connections', str(args.pinned_connections)]
                    if version == "old" and not args.baseline_v3:
                        cmd.append("--compare-v2")
                    subprocess.run(cmd, check=True)
                    files = list(sample.glob('*/comparison.json'))
                    if len(files) != 1:
                        raise RuntimeError('missing or ambiguous sample')
                    samples[version].append(json.loads(files[0].read_text()))
                    gate = files[0].with_name('comparison-gate.json')
                    gates[version].append(json.loads(gate.read_text()))
            result = classify_round(samples, gates)
            summary['rounds'].append({'samples': samples, **result})
            outcome = decision(summary['rounds'])
            summary['decision'] = outcome
            save()
            if outcome == 'pass':
                summary['passed'] = True
                save()
                return
        summary['passed'] = False
        save()
        raise SystemExit('confirmed performance regression' if outcome == 'confirmed_regression'
                         else 'comparison inconclusive: saturated or inconsistent rounds')


if __name__ == '__main__':
    main()

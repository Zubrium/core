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


def prepare_baseline(tmp, base_sha):
    baseline = tmp / 'baseline'; baseline.mkdir()
    archive = tmp / 'baseline.tar'
    with archive.open('wb') as out:
        subprocess.run(['git', 'archive', base_sha], cwd=ROOT, stdout=out, check=True)
    subprocess.run(['tar', '-xf', str(archive), '-C', str(baseline)], check=True)
    harness = Path('tests/load/compare-fixed/main.go')
    # Use the same harness for both revisions, changing only the module path.
    # The fixture and implementation remain those of each respective revision.
    expected = (ROOT / harness).read_text().replace('github.com/Zubrium/core/v3/', 'github.com/Zubrium/core/v2/')
    if not (baseline / harness).is_file():
        raise ValueError('baseline has no comparison harness')
    (baseline / harness).write_text(expected)
    return baseline


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--backend', required=True, choices=('sqlite-fs', 'sqlite-minio', 'postgres-fs', 'postgres-minio', 'mariadb-fs', 'mariadb-minio'))
    parser.add_argument('--rps', required=True, type=int)
    parser.add_argument('--seconds', required=True, type=int)
    parser.add_argument('--atlas', required=True, type=Path)
    parser.add_argument('--jmeter', required=True, type=Path)
    parser.add_argument('--minio-binary', required=True, type=Path)
    parser.add_argument('--report-root', required=True, type=Path)
    parser.add_argument('--baseline', default='v2.0.1')
    args = parser.parse_args()
    if not (1 <= args.rps <= 10000 and 1 <= args.seconds <= 3600):
        parser.error('RPS and duration must be positive and within limits')
    report = args.report_root.resolve()
    report.mkdir(mode=0o700, parents=True, exist_ok=False)
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    base_sha = subprocess.check_output(['git', 'rev-parse', args.baseline + '^{commit}'], cwd=ROOT, text=True).strip()
    summary = {'sha': sha, 'baseline': base_sha, 'backend': args.backend, 'target_rps': args.rps,
               'seconds': args.seconds, 'samples_per_version': 3, 'host': platform.platform(),
               'logical_cpus': os.cpu_count(), 'operation': 'mixed.json deterministic sequence', 'rounds': []}
    def save():
        (report / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    save()
    with tempfile.TemporaryDirectory(prefix='core-compare-build-') as tmp:
        tmp = Path(tmp)
        baseline = prepare_baseline(tmp, base_sha)
        binaries = {}
        for version, source in (('old', baseline), ('new', ROOT)):
            binary, init = tmp / (version + '-bench'), tmp / (version + '-init')
            build(source, binary, init)
            binaries[version] = (binary, init)
        for round_number in (1, 2):
            samples = {'old': [], 'new': []}
            for index in range(3):
                order = ('old', 'new') if index % 2 == 0 else ('new', 'old')
                for version in order:
                    binary, init = binaries[version]
                    sample = report / f'round-{round_number}-{index + 1}-{version}'
                    cmd = ['python3', str(ROOT / 'tests/load/real-matrix.py'), '--profile', 'compare',
                           '--backend', args.backend, '--atlas', str(args.atlas.resolve()), '--jmeter', str(args.jmeter.resolve()),
                           '--minio-binary', str(args.minio_binary.resolve()), '--report-root', str(sample),
                           '--compare-binary', str(binary), '--compare-init', str(init),
                           '--compare-rps', str(args.rps), '--compare-seconds', str(args.seconds)]
                    if version == "old":
                        cmd.append("--compare-v2")
                    subprocess.run(cmd, check=True)
                    files = list(sample.glob('*/comparison.json'))
                    if len(files) != 1:
                        raise RuntimeError('missing or ambiguous sample')
                    samples[version].append(json.loads(files[0].read_text()))
            result = evaluate(samples)
            summary['rounds'].append({'samples': samples, **result}); save()
            if not result['regressions']:
                summary['passed'] = True; save(); return
        summary['passed'] = False; save()
        raise SystemExit('confirmed performance regression')


if __name__ == '__main__':
    main()

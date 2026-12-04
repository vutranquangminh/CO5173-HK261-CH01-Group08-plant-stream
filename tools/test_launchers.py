"""Exercise startup ordering, failure propagation and stop ownership without a Docker daemon."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class Launchers(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / 'tools').mkdir()
        for name in ('start.sh', 'stop.sh', 'tools/stack.sh'):
            shutil.copyfile(ROOT / name, self.root / name)
        for name in ('simulator/target/plant-stream-simulator.jar', 'spark/target/spark-jobs.jar'):
            path = self.root / name
            path.parent.mkdir(parents=True)
            path.touch()
        bin_dir = self.root / 'bin'
        bin_dir.mkdir()
        docker = bin_dir / 'docker'
        docker.write_text('''#!/usr/bin/env bash
set -eu
printf '%s\\n' "$*" >> "$CALL_LOG"
if [[ -n "${FAIL_MATCH:-}" && "$*" == *"$FAIL_MATCH"* ]]; then exit 23; fi
if [[ "$1" == ps ]]; then printf '%s' "${CONTAINER_IDS:-}"; fi
if [[ "$1" == inspect ]]; then printf '%s' "${OWNER_DIR:-$(pwd -P)}"; fi
if [[ "$*" == *'ps --status running --services' ]]; then printf '%s' "${RUNNING:-}"; fi
''', encoding='utf-8')
        docker.chmod(0o755)
        self.env = dict(os.environ, PATH=str(bin_dir) + os.pathsep + os.environ['PATH'],
                        CALL_LOG=str(self.root / 'calls.log'), PLANT_STREAM_PROJECT='launcher-test')
        for key in ('FAIL_MATCH', 'CONTAINER_IDS', 'OWNER_DIR', 'RUNNING', 'MAINT_PATH'):
            self.env.pop(key, None)

    def run_script(self, script='start.sh', *args, **environment):
        return subprocess.run(['bash', str(self.root / script), *args], cwd=self.root,
                              env=dict(self.env, **environment), text=True, capture_output=True)

    def calls(self):
        return (self.root / 'calls.log').read_text()

    def test_build_and_baselines_precede_live_jobs(self):
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.calls()
        stages = ['maven -pl simulator,spark -am', 'build backend frontend',
                  'up -d --wait kafka cassandra', 'run --rm kafka-init', 'run --rm cassandra-init',
                  '--scenario simulator/scenarios/normal.yaml --seconds 90',
                  'spark raw_to_parquet', 'KEYSPACE=plant -e GROUP_JOBS=br3_baseline',
                  'KEYSPACE=plant_b -e GROUP_JOBS=br3_baseline',
                  'up -d --no-build --wait backend frontend',
                  'up -d --no-build demo-sim demo-streams demo-batch demo-batch-b']
        positions = [calls.index(stage) for stage in stages]
        self.assertEqual(positions, sorted(positions))
        self.assertNotIn('br4_maintenance_log', calls)

    def test_initialization_failure_prevents_live_services(self):
        result = self.run_script(FAIL_MATCH='KEYSPACE=plant_b')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('up -d --no-build', self.calls())
        self.assertIn('Startup failed', result.stderr)

    def test_foreign_checkout_is_never_stopped(self):
        result = self.run_script('stop.sh', CONTAINER_IDS='foreign', OWNER_DIR='/another/checkout')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('down', self.calls())

    def test_stop_retains_volumes_and_covers_one_off_containers(self):
        result = self.run_script('stop.sh', CONTAINER_IDS='owned')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('-p launcher-test', self.calls())
        self.assertIn('down --remove-orphans', self.calls())
        self.assertNotIn('--volumes', self.calls())

    def test_check_does_not_build_or_start(self):
        result = self.run_script('start.sh', '--check')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('run --rm', self.calls())
        self.assertNotIn('up -d', self.calls())

    def test_running_stack_is_not_rebuilt(self):
        result = self.run_script(RUNNING='demo-streams')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('maven', self.calls())

    def test_no_build_requires_both_java_jars(self):
        (self.root / 'simulator/target/plant-stream-simulator.jar').unlink()
        result = self.run_script('start.sh', '--no-build')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('up -d', self.calls())

    def test_optional_maintenance_is_imported_in_both_keyspaces(self):
        result = self.run_script(MAINT_PATH='/opt/app/input/maintenance.csv')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.calls().count('GROUP_JOBS=br3_baseline,br4_maintenance_log'), 2)


if __name__ == '__main__':
    unittest.main()

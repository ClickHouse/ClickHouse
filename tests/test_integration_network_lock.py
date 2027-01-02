"""Run with the integration runner's Python dependencies, outside its Docker fixtures."""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from filelock import FileLock


class NetworkLockTest(unittest.TestCase):
    def test_worker_import_preserves_live_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            lock_path = root / "docker_net.lock"

            # Redirect paths before the fresh interpreter executes any helper code.
            helpers = root / "integration" / "helpers"
            (root / "config").symlink_to(
                Path(__file__).resolve().parent / "config", target_is_directory=True
            )
            shutil.copytree(
                Path(__file__).parent / "integration" / "helpers",
                helpers,
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
            )
            cluster = helpers / "cluster.py"
            source = cluster.read_text()
            original = '"/tmp/docker_net.lock"'
            self.assertIn(original, source)
            cluster.write_text(source.replace(original, repr(str(lock_path))))

            with FileLock(lock_path):
                subprocess.run(
                    [sys.executable, "-c", WORKER, str(lock_path)],
                    cwd=helpers.parent,
                    env=dict(os.environ, CLICKHOUSE_TESTS_BASE_CONFIG_DIR=str(root)),
                    check=True,
                    timeout=30,
                )

            with FileLock(lock_path, timeout=0):
                pass


WORKER = """
import sys
from filelock import FileLock, Timeout
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))
from helpers.cluster import NET_LOCK_PATH

if NET_LOCK_PATH != sys.argv[1]:
    raise AssertionError("Worker did not import the isolated helper")

try:
    with FileLock(NET_LOCK_PATH, timeout=0):
        raise AssertionError("Worker acquired the network lock while it was held")
except Timeout:
    pass
"""


if __name__ == "__main__":
    unittest.main()

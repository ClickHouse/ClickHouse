import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from helpers import cluster


class TestPortPoolManager(unittest.TestCase):
    def test_retry_after_interrupted_write(self):
        def interrupt_write(data, stream, **kwargs):
            stream.write('{"used_ports": [')
            stream.flush()
            raise OSError("interrupted write")

        pool = cluster.PortPoolManager
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ports.json"
            original = json.dumps({"used_ports": [pool.START_PORT]})
            path.write_text(original, encoding="utf-8")

            with patch.object(pool, "PORTS_FILE", path), patch.object(
                cluster, "is_port_free", return_value=True
            ):
                with patch.object(cluster.json, "dump", interrupt_write):
                    with self.assertRaisesRegex(OSError, "interrupted write"):
                        pool._allocate_port()

                self.assertEqual(path.read_text(encoding="utf-8"), original)
                self.assertEqual(list(path.parent.iterdir()), [path])

                self.assertEqual(pool._allocate_port(), pool.START_PORT + 1)
                self.assertEqual(
                    json.loads(path.read_text(encoding="utf-8")),
                    {"used_ports": [pool.START_PORT, pool.START_PORT + 1]},
                )

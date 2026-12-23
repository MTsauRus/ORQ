import tempfile
import unittest
import zipfile
from pathlib import Path
from bench.sim.legacy_writer import require_legacy_writer, require_legacy_compose


class LegacyWriterTest(unittest.TestCase):
    def test_native_writer_is_rejected_before_legacy_benchmark(self):
        with tempfile.TemporaryDirectory() as directory:
            jar = Path(directory) / 'backend.jar'
            prefix = 'BOOT-INF/classes/ssafy/a508/logcollector/store/'
            with zipfile.ZipFile(jar, 'w') as archive:
                archive.writestr(prefix + 'LogWriter.class', b'synthetic')
                archive.writestr(prefix + 'LogBodyCodec.class', b'synthetic')
            with self.assertRaisesRegex(ValueError, 'pre-STO-403'):
                require_legacy_writer(jar)

    def test_legacy_jar_and_explicit_mount_are_accepted(self):
        with tempfile.TemporaryDirectory() as directory:
            jar = Path(directory) / 'backend.jar'
            with zipfile.ZipFile(jar, 'w') as archive:
                archive.writestr('BOOT-INF/classes/ssafy/a508/logcollector/store/LogWriter.class', b'synthetic')
            config = {'services': {'backend': {'volumes': [{'source': str(jar), 'target': '/app/app.jar'}]}}}
            self.assertEqual(require_legacy_compose(config), jar.resolve())

    def test_missing_explicit_mount_fails_closed(self):
        with self.assertRaises(ValueError):
            require_legacy_compose({'services': {'backend': {'volumes': []}}})

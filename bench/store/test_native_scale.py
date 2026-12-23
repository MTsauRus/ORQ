"""Synthetic, in-memory checks for the scale validation fingerprints."""
import hashlib
import io
from pathlib import Path
import struct
import unittest

from check_native_scale import ValidationError, database_fingerprint, local_fingerprint, source_path


class Fragmented(io.BytesIO):
    def read(self, size=-1):
        return super().read(min(size, 7))


class NativeScaleValidationTest(unittest.TestCase):
    def test_full_offset_and_length_fingerprint_survives_network_fragmentation(self):
        source = b'{"x":1}\n{"x":2}\r\n{"x":3}'
        local = local_fingerprint(io.BytesIO(source))
        pairs = [(0, 7), (8, 7), (17, 7)]
        remote = database_fingerprint(Fragmented(b''.join(struct.pack('<QQ', *pair) for pair in pairs)))
        self.assertEqual(local['rows'], remote['rows'])
        self.assertEqual(local['raw_bytes'], remote['raw_bytes'])
        self.assertEqual(local['offset_length_sha256'], remote['offset_length_sha256'])
        self.assertEqual(local['first_sha256'], hashlib.sha256(b'{"x":1}').hexdigest())
        self.assertEqual(local['last_sha256'], hashlib.sha256(b'{"x":3}').hexdigest())

    def test_interior_offset_shift_is_detected_despite_same_count_and_endpoints(self):
        correct = b''.join(struct.pack('<QQ', offset, 7) for offset in (0, 8, 16, 24))
        changed = b''.join(struct.pack('<QQ', offset, 7) for offset in (0, 7, 15, 24))
        left = database_fingerprint(io.BytesIO(correct))
        right = database_fingerprint(io.BytesIO(changed))
        for key in ('rows', 'first_offset', 'last_offset'):
            self.assertEqual(left[key], right[key])
        self.assertNotEqual(left['offset_length_sha256'], right['offset_length_sha256'])

    def test_cross_table_duplicates_and_truncated_or_unordered_responses(self):
        repeated = b''.join(struct.pack('<QQ', offset, 7) for offset in (0, 8, 8, 16))
        result = database_fingerprint(io.BytesIO(repeated))
        self.assertEqual(result['cross_table_duplicate_rows'], 1)
        self.assertEqual(result['duplicate_offset_examples'], [8])
        with self.assertRaisesRegex(ValidationError, 'TRUNCATED'):
            database_fingerprint(io.BytesIO(repeated[:-1]))
        with self.assertRaisesRegex(ValidationError, 'NOT_ORDERED'):
            database_fingerprint(io.BytesIO(struct.pack('<QQQQ', 10, 7, 5, 7)))

    def test_manifest_path_cannot_escape_runs_directory(self):
        runs = Path.cwd()
        for source in ('../outside.jsonl', '/outside.jsonl', '..\\outside.jsonl'):
            with self.assertRaises(ValidationError):
                source_path(runs, source)


if __name__ == '__main__':
    unittest.main()

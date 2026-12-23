"""Synthetic in-memory correctness checks; never contacts the running pipeline."""
import json
import unittest

from benchmark_native_scale import (ORDER, approved_limits, count_sql, epoch_ms,
    page_checks, row_matches, scalar_match, select_cases, sql_matches_request, string_values, validation_mode)
from check_native_scale import ValidationError


class NativeSearchBenchmarkTest(unittest.TestCase):
    def test_diagnostic_mode_cannot_accept_partial_validation(self):
        with self.assertRaises(ValidationError):
            validation_mode({'expected_rows': 200_000_000, 'normal_rows': 200_000_000,
                'failure_rows': 0, 'manifest_files': 1, 'completed_files': 0}, True)

    def test_diagnostic_mode_retains_integrity_failure_and_requires_complete_coverage(self):
        verification = {'expected_rows': 200_000_000, 'normal_rows': 200_000_000,
            'failure_rows': 0, 'manifest_files': 1, 'completed_files': 1,
            'source_rows_scanned': 200_000_000, 'passed': False,
            'checks': {k: True for k in ('native_schema_and_indexes_present',
                'manifest_and_source_files_agree', 'all_expected_files_and_no_extra_source',
                'all_logical_rows_present', 'no_cross_table_duplicate_identity',
                'every_file_row_count_matches', 'data_stayed_quiescent_during_validation')}}
        verification['checks']['every_offset_and_raw_length_fingerprint_matches'] = False
        with self.assertRaises(ValidationError):
            validation_mode(verification)
        self.assertIs(validation_mode(verification, True), False)
        verification['checks']['all_logical_rows_present'] = False
        with self.assertRaises(ValidationError):
            validation_mode(verification, True)

    def setUp(self):
        self.base = {'from': '2030-01-01T00:00:00.000Z', 'to': '2030-01-01T00:00:01.000Z',
                     'device_ids': ['TEST-DEVICE'], 'limit': 50}
        self.data = {'mth': 'SyntheticMethod', 'result': 'fail', 'err': 'synthetic fault',
                     'carrier_id': 'C_%01', 'numeric_key': 54321, 'phase': 'start', 'flag': True,
                     'nested': {'message': 'literal%_ quote" path\\'}, 'array': ['only value', 72, False]}
        self.raw = json.dumps({'time': '2030-01-01T00:00:00.123Z', 'lvl': 'INFO', 'grp': 'QA', 'ev': 'TEST', 'data': self.data})
        self.row = {'device_id': 'TEST-DEVICE', 'source': 'replay/TEST-DEVICE/SideLogger/SIDEA_test.jsonl',
                    'offset': 100, 'event_time': '2030-01-01T00:00:00.123Z', 'storage_status': 'stored',
                    'search_text': ' '.join(string_values(self.data))}

    def test_text_uses_values_without_keys_numbers_booleans_or_wildcards(self):
        for text in ('SyntheticMethod', 'literal%_', 'quote" path\\', 'only value'):
            self.assertTrue(row_matches(self.row, self.raw, {**self.base, 'text': text}))
        for text in ('numeric_key', '54321', 'true', 'literal-anything', '72'):
            self.assertFalse(row_matches(self.row, self.raw, {**self.base, 'text': text}))

    def test_original_value_predicates_distinguish_type_and_missing(self):
        self.assertTrue(row_matches(self.row, self.raw, {**self.base, 'only_errors': True,
            'carrier_id': {'value': 'C_%', 'match': 'prefix'}, 'message': 'fault',
            'data': [{'path': 'numeric_key', 'op': '>=', 'value': 54321}, {'path': 'flag', 'op': '=', 'value': True}]}))
        self.assertFalse(scalar_match(True, {'value': 1, 'op': '='}))
        self.assertFalse(scalar_match(None, {'value': 'anything', 'op': '!='}))
        self.assertFalse(row_matches(self.row, self.raw, {**self.base, 'to': self.row['event_time']}))
        self.assertTrue(row_matches(self.row, self.raw, {**self.base, 'from': self.row['event_time']}))

    def test_four_key_cursor_and_duplicate_detection(self):
        second = {**self.row, 'offset': 99}
        cursor = {key: second[key] for key in ('event_time', 'device_id', 'source', 'offset')}
        checks = page_checks({'rows': [self.row, second], 'next_cursor': cursor}, {**self.base, 'limit': 2})
        self.assertTrue(all(checks.values()))
        self.assertFalse(page_checks({'rows': [self.row, self.row], 'next_cursor': None}, self.base)['no_duplicate_identity'])
        self.assertTrue(row_matches(second, self.raw, {**self.base, 'cursor': self.row}))
        self.assertFalse(row_matches(self.row, self.raw, {**self.base, 'cursor': self.row}))

    def test_sql_log_matching_ignores_select_noise_expression_and_rejects_other_request(self):
        sql = ("SELECT device_id, source, dynamicElement(data.`gate`, 'String') AS noise_class "
               f"FROM logs_v2 FINAL WHERE event_time >= fromUnixTimestamp64Milli({epoch_ms(self.base['from'])}, 'UTC') "
               f"AND event_time < fromUnixTimestamp64Milli({epoch_ms(self.base['to'])}, 'UTC') "
               "AND device_id IN ['TEST-DEVICE']" + ORDER + '51')
        self.assertTrue(sql_matches_request(sql, self.base))
        self.assertFalse(sql_matches_request(sql, {**self.base, 'text': 'different'}))
        self.assertFalse(sql_matches_request(sql, {**self.base, 'limit': 500}))
        counted = count_sql(sql)
        self.assertTrue(counted.startswith('SELECT count() AS n FROM logs_v2 FINAL'))
        self.assertNotIn('ORDER BY', counted)
        self.assertNotIn('dynamicElement', counted)
        recorded = sql.replace('`offset`', 'offset').replace('LIMIT 51', "LIMIT _CAST(51, 'UInt32')")
        self.assertTrue(sql_matches_request(recorded, self.base))
        self.assertEqual(count_sql(recorded), counted)

    def test_case_selection_uses_existing_scalars_and_keeps_probe_anchors_private(self):
        sample = {'parsed': json.loads(self.raw), 'relative_source': 'SideLogger/SIDEA_test.jsonl', 'offset': 100}
        cases = select_cases([sample], self.base, 'TEST-DEVICE', {'numeric_key', 'phase', 'flag'})
        names = {case['name'] for case in cases}
        self.assertTrue({'all_devices_limit50', 'all_devices_limit500', 'native_scalar_number',
            'native_scalar_boolean', 'native_scalar_string', 'key_excluded_from_text', 'number_excluded_from_text'} <= names)
        for case in cases:
            self.assertLessEqual(case['request']['limit'], 500)
            if 'excluded_anchor' in case:
                self.assertEqual(case['excluded_anchor']['offset'], 100)

    def test_resource_limit_observation_never_fills_missing_values_with_assumptions(self):
        self.assertTrue(approved_limits({'memory_limit': '3221225472', 'thread_limit': '2', 'time_limit': '10'}))
        self.assertFalse(approved_limits({'memory_limit': '', 'thread_limit': '2', 'time_limit': '10'}))
        self.assertFalse(approved_limits({'memory_limit': '3221225472', 'thread_limit': '8', 'time_limit': '10'}))


if __name__ == '__main__':
    unittest.main()

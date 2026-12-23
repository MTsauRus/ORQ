"""Delivery accounting must not call an ambiguous ACK or lost identity a success."""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
import subprocess
import time

import measure_scale


class DeliveryAccountingTest(unittest.TestCase):
    def check_phase(self, status, omit_last=False):
        stored = set()

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                rows = [json.loads(line) for line in self.rfile.read(int(self.headers['Content-Length'])).splitlines()]
                stored.update(row['offset'] for row in rows)
                self.send_response(status)
                self.end_headers()
                self.wfile.write(json.dumps({'accepted': len(rows)} if status == 200
                                           else {'error': 'KAFKA_UNAVAILABLE'}).encode())

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        args = SimpleNamespace(base_url=f'http://127.0.0.1:{server.server_port}', rate=100, batch=2,
                               connections=1, padding=1, query_rate=0, project='', timeout=2,
                               max_errors=10, store_timeout=.01)

        def observed(*args):
            return stored - {max(stored)} if omit_last and stored else stored.copy()

        try:
            with patch.object(measure_scale, 'stored_offsets', observed):
                return measure_scale.phase(args, .02, 'test')
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_exact_delivery_passes(self):
        result = self.check_phase(200)
        self.assertTrue(result['passed'])
        self.assertEqual(result['confirmed_lines'], 4)

    def test_failed_ack_with_persisted_rows_is_ambiguous(self):
        result = self.check_phase(503)
        self.assertFalse(result['passed'])
        self.assertEqual(result['confirmed_lines'], 0)
        self.assertEqual(result['unconfirmed_stored'], 4)

    def test_missing_confirmed_identity_fails(self):
        result = self.check_phase(200, omit_last=True)
        self.assertFalse(result['passed'])
        self.assertEqual(result['confirmed_missing'], 1)

    def test_storage_fault_restores_even_if_stop_reports_failure(self):
        args = SimpleNamespace(project='oht-lb-scale', store_outage_seconds=4)
        cancel = Mock()
        cancel.wait.return_value = False
        events = []
        with patch.object(measure_scale.subprocess, 'run', side_effect=[
                subprocess.CalledProcessError(1, ['docker', 'compose', 'stop']), Mock(returncode=0)]) as run:
            measure_scale.store_outage(args, time.monotonic() - 4, cancel, events)
        self.assertEqual(run.call_count, 2)
        self.assertIn('up', run.call_args_list[1].args[0])
        self.assertEqual(events[-1]['event'], 'clickhouse_restored')


if __name__ == '__main__':
    unittest.main()

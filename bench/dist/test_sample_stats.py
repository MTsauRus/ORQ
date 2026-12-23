"""sample_stats 단위 검사 — docker stats · meminfo 출력의 합성 표본만."""
from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sample_stats as ss  # noqa: E402

STATS_LINE = json.dumps({"BlockIO": "12.3MB / 4.56GB", "CPUPerc": "123.45%", "Container": "abc123def456", "ID": "abc123def456",
                         "MemPerc": "3.21%", "MemUsage": "512.5MiB / 15.37GiB", "Name": "oht-dist-store-1", "NetIO": "1.2kB / 3.4MB", "PIDs": "42"})
MEMINFO = "MemTotal:       16119580 kB\nMemFree:         1234 kB\nMemAvailable:   10485760 kB\nCached:  5 kB\nBogus: x\n"


class Parsing(unittest.TestCase):
    def test_parse_size(self):
        self.assertEqual(ss.parse_size('1.5kB'), 1500)
        self.assertEqual(ss.parse_size('512.5MiB'), int(512.5 * 1024 ** 2))
        self.assertEqual(ss.parse_size('0B'), 0)
        self.assertIsNone(ss.parse_size('--'))
        self.assertIsNone(ss.parse_size('3 parsecs'))

    def test_parse_stats_line(self):
        row = ss.parse_stats_line(STATS_LINE)
        self.assertEqual(row['name'], 'oht-dist-store-1')
        self.assertEqual(row['cpu_pct'], 123.45)
        self.assertEqual(row['mem_bytes'], int(512.5 * 1024 ** 2))
        self.assertEqual(row['mem_limit_bytes'], int(15.37 * 1024 ** 3))
        self.assertEqual(row['net_rx_bytes'], 1200)
        self.assertEqual(row['blk_write_bytes'], int(4.56 * 1000 ** 3))
        self.assertEqual(row['pids'], 42)
        self.assertIsNone(ss.parse_stats_line('not json'))

    def test_parse_meminfo(self):
        m = ss.parse_meminfo(MEMINFO)
        self.assertEqual(m['MemTotal'], 16119580 * 1024)
        self.assertEqual(m['MemAvailable'], 10485760 * 1024)
        self.assertNotIn('Bogus', m)

    def test_summarize(self):
        samples = [{'containers': {'store': {'cpu_pct': 10.0, 'mem_bytes': 100, 'net_rx_bytes': 1, 'net_tx_bytes': 2}}, 'vm': {'MemAvailable': 50}},
                   {'containers': {'store': {'cpu_pct': 30.0, 'mem_bytes': 300, 'net_rx_bytes': 5, 'net_tx_bytes': 6}}, 'vm': {'MemAvailable': 40}}]
        s = ss.summarize(samples)
        self.assertEqual(s['samples'], 2)
        self.assertEqual(s['containers']['store']['cpu_pct_max'], 30.0)
        self.assertEqual(s['containers']['store']['cpu_pct_avg'], 20.0)
        self.assertEqual(s['containers']['store']['mem_bytes_max'], 300)
        self.assertEqual(s['containers']['store']['net_rx_bytes_last'], 5)
        self.assertEqual(s['vm_mem_available_min_bytes'], 40)


class FakeDocker(ss.Docker):
    def __init__(self):
        super().__init__()
        self.calls = 0

    def run(self, args, timeout=60):
        self.calls += 1
        if args[0] == 'ps':
            return 0, 'abc123def456\tstore\nfedcba654321\tkafka\n'
        if args[0] == 'stats':
            return 0, STATS_LINE + '\n' + json.dumps({"ID": "fedcba654321", "Name": "oht-dist-kafka-1", "CPUPerc": "5.00%",
                                                      "MemUsage": "600MiB / 15.37GiB", "NetIO": "0B / 0B", "BlockIO": "0B / 0B", "PIDs": "7"}) + '\n'
        if args[0] == 'exec':
            return 0, MEMINFO
        return 1, 'unexpected'


class Run(unittest.TestCase):
    def test_run_writes_json_under_data(self):
        out = ss.ROOT / 'data' / 'scratch' / 'OPS-814' / '_unittest' / 'stats.json'
        try:
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = ss.run(['--project', 'oht-dist', '--seconds', '0', '--output', str(out), '--label', 't'], docker=FakeDocker(), sleep=lambda s: None)
            self.assertEqual(code, 0)
            doc = json.loads(out.read_text(encoding='utf-8'))
            self.assertEqual(doc['label'], 't')
            self.assertEqual(len(doc['samples']), 1)
            self.assertEqual(set(doc['samples'][0]['containers']), {'store', 'kafka'})
            self.assertEqual(doc['samples'][0]['vm']['MemTotal'], 16119580 * 1024)
            self.assertEqual(doc['summary']['containers']['kafka']['cpu_pct_max'], 5.0)
        finally:
            if out.exists():
                out.unlink()
                try:
                    out.parent.rmdir()
                except OSError:
                    pass

    def test_output_outside_data_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(SystemExit):
                ss.run(['--seconds', '0', '--output', str(Path(d) / 'x.json')], docker=FakeDocker(), sleep=lambda s: None)


if __name__ == '__main__':
    unittest.main()

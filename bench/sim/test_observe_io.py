"""Synthetic proc data only; no provided generator or Docker required."""
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

from bench.sim import observe_io as io


def proc_stat(pid=123, parent=1, state='S', cpu=100, start=20, delay=0):
    fields = ['0'] * 50
    for index, value in {0: state, 1: parent, 11: cpu, 12: 0, 19: start, 39: delay}.items():
        fields[index] = str(value)
    return f'{pid} (worker ) name) ' + ' '.join(fields)


def sample(at=1, cpu=100, delay=0, enabled=True, state='S', wchan='hrtimer_nanosleep', start=20):
    stat = io.parse_stat(proc_stat(cpu=cpu, state=state, start=start, delay=delay))
    stat['wchan'] = wchan
    return {'at': at, 'sample_seconds': 0.001, 'roots': [123],
            'tasks': {f'123:123:{start}': stat},
            'processes': {f'123:{start}': dict.fromkeys(io.IO_KEYS, 100)},
            'delayacct_enabled_now': enabled}


class ParsingTest(unittest.TestCase):
    def test_proc_stat_handles_parentheses_and_fields(self):
        stat = io.parse_stat(proc_stat(parent=80, state='D', cpu=205, start=999, delay=7))
        self.assertEqual(stat, {'ppid': 80, 'state': 'D', 'cpu_ticks': 205, 'start_ticks': 999, 'blkio_ticks': 7})

    def test_io_missing_is_not_zero(self):
        self.assertIsNone(io.parse_io(None))
        self.assertIsNone(io.parse_io('wchar: 55\n')['write_bytes'])

    def test_exact_generator_selection_with_children_without_reading_logs(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            for pid, parent, command in [(201, 1, 'python\0/secret/ohtsim.pyz\0'),
                                         (202, 201, 'worker\0'), (203, 1, 'python\0not-ohtsim.pyz\0'),
                                         (204, 1, 'python\0-c\0print(ohtsim.pyz)\0')]:
                directory = proc / str(pid)
                directory.mkdir()
                (directory / 'stat').write_text(proc_stat(pid=pid, parent=parent))
                (directory / 'cmdline').write_text(command)
            selected, roots = io.selected_processes(proc, 'ohtsim.pyz')
            self.assertEqual(roots, [201])
            self.assertEqual(set(selected), {201, 202})
            selected, roots = io.selected_processes(proc, 'unused', pid=203)
            self.assertEqual(set(selected), {203})


class EvidenceTest(unittest.TestCase):
    def test_cpu_one_core_and_io_delta(self):
        before, after = sample(), sample(at=3, cpu=300)
        after['processes']['123:20']['wchar'] = 900
        row = io.interval(before, after, 100)
        self.assertEqual(row['cpu_percent_one_core'], 100)
        self.assertEqual(row['io_delta']['wchar'], 800)
        self.assertEqual(io.summarize([row])['finding'], 'CPU_BUSY_OBSERVED')

    def test_disabled_delayacct_is_unknown(self):
        row = io.interval(sample(enabled=False), sample(at=2, enabled=False), 100)
        summary = io.summarize([row])
        self.assertIsNone(summary['blkio_wait_seconds'])
        self.assertEqual(summary['finding'], 'INCONCLUSIVE')

    def test_sleep_or_generic_d_state_does_not_prove_disk_wait(self):
        for state in ('S', 'D'):
            row = io.interval(sample(), sample(at=2, state=state), 100)
            self.assertEqual(io.summarize([row])['finding'], 'INCONCLUSIVE')

    def test_observed_block_delay_and_file_wait_are_distinct(self):
        row = io.interval(sample(), sample(at=2, delay=3), 100)
        summary = io.summarize([row])
        self.assertEqual(summary['finding'], 'BLOCK_IO_WAIT_OBSERVED')
        self.assertAlmostEqual(summary['blkio_wait_seconds'], 0.03)
        row = io.interval(sample(enabled=False), sample(at=2, enabled=False, state='D',
                                                       wchan='balance_dirty_pages'), 100)
        self.assertEqual(io.summarize([row])['finding'], 'FILE_IO_WAIT_SUSPECTED')

    def test_pid_reuse_does_not_create_huge_or_negative_rate(self):
        row = io.interval(sample(), sample(at=2, cpu=9000, start=300), 100)
        self.assertIsNone(row['cpu_seconds'])
        self.assertIsNone(row['io_delta']['wchar'])
        self.assertEqual(row['new_threads'], 1)
        self.assertEqual(row['lost_threads'], 1)

    def test_permission_loss_does_not_become_zero_io(self):
        after = sample(at=2)
        after['processes']['123:20'] = None
        row = io.interval(sample(), after, 100)
        self.assertIsNone(io.summarize([row])['io_deltas']['write_bytes'])
        self.assertEqual(io.summarize([row])['io_measured_samples']['write_bytes'], 0)

    def test_counter_decrease_is_unknown(self):
        row = io.interval(sample(cpu=500, delay=500), sample(at=2, cpu=1, delay=1), 100)
        self.assertIsNone(row['cpu_seconds'])
        self.assertIsNone(row['blkio_wait_seconds'])

    def test_no_process_is_not_a_pass(self):
        after = sample(at=2)
        after.update(tasks={}, processes={})
        self.assertEqual(io.summarize([io.interval(sample(), after, 100)])['finding'], 'NO_GENERATOR_OBSERVED')

    def test_cpu_average_is_time_weighted(self):
        first = io.interval(sample(), sample(at=2, cpu=200), 100)
        second = io.interval(sample(at=2, cpu=200), sample(at=5, cpu=200), 100)
        self.assertEqual(io.summarize([first, second])['cpu_percent_one_core'], 25)

    def test_new_report_does_not_overwrite_existing_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / 'report.json'
            target.write_text('original')
            with self.assertRaises(SystemExit), mock.patch('sys.stderr'):
                io.main(['--out', str(target)])
            self.assertEqual(target.read_text(), 'original')


class WindowsTest(unittest.TestCase):
    def fake_api(self, denied=False):
        class AccessDenied(Exception):
            pass

        class NoSuchProcess(Exception):
            pass

        process = mock.Mock(pid=1234)
        process.cmdline.return_value = ['python.exe', r'C:\data\OHTSIM.PYZ']
        process.children.return_value = []
        process.parents.return_value = []
        process.create_time.return_value = 1000.25
        process.cpu_times.return_value = SimpleNamespace(user=2.0, system=0.25)
        process.io_counters.return_value = SimpleNamespace(write_bytes=1000, write_count=10)
        process.is_running.return_value = True
        if denied:
            process.io_counters.side_effect = AccessDenied()
        api = SimpleNamespace(Process=mock.Mock(return_value=process),
                              process_iter=lambda: [process], AccessDenied=AccessDenied, NoSuchProcess=NoSuchProcess)
        return api, process

    def test_windows_process_cpu_and_logical_io_not_disk_wait(self):
        api, process = self.fake_api()
        before = io.windows_snapshot(psutil_module=api)
        process.cpu_times.return_value = SimpleNamespace(user=3.0, system=0.25)
        process.io_counters.return_value = SimpleNamespace(write_bytes=3000, write_count=11)
        after = io.windows_snapshot(psutil_module=api)
        before['at'], after['at'] = 10, 12
        row = io.interval(before, after, 1)
        self.assertEqual(row['cpu_percent_one_core'], 50)
        self.assertEqual(row['io_delta']['wchar'], 2000)
        self.assertIsNone(row['io_delta']['write_bytes'])
        self.assertIsNone(row['states'])
        self.assertIsNone(row['blkio_wait_seconds'])
        self.assertIsNone(io.summarize([row])['d_state_samples'])
        self.assertEqual(io.summarize([row])['finding'], 'INCONCLUSIVE')

    def test_windows_permission_loss_and_exited_pid(self):
        api, process = self.fake_api(denied=True)
        snapshot = io.windows_snapshot(psutil_module=api)
        self.assertIsNone(next(iter(snapshot['processes'].values())))
        api.Process.side_effect = api.NoSuchProcess()
        self.assertEqual(io.windows_snapshot(pid=1234, psutil_module=api)['processes'], {})

    def test_windows_children_are_included_once(self):
        api, process = self.fake_api()
        child = mock.Mock(pid=1235)
        child.create_time.return_value = 1000.5
        child.cpu_times.return_value = SimpleNamespace(user=1.0, system=0.0)
        child.io_counters.return_value = SimpleNamespace(write_bytes=100, write_count=1)
        child.is_running.return_value = True
        process.children.return_value = [child, child]
        snapshot = io.windows_snapshot(psutil_module=api)
        self.assertEqual(len(snapshot['processes']), 2)
        self.assertEqual(len(snapshot['tasks']), 2)

    def test_observer_uv_parent_is_not_selected_by_match_argument(self):
        api, process = self.fake_api()
        process.parents.return_value = [SimpleNamespace(pid=1234)]
        self.assertEqual(io.windows_snapshot(psutil_module=api)['processes'], {})


if __name__ == '__main__':
    unittest.main()

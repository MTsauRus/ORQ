import builtins
import contextlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

from bench.sim.profile_generator import TimedFile, Timings, main, measured_open


class FileTimingTest(unittest.TestCase):
    def test_return_values_contents_and_context_close_are_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            output=Path(tmp)
            times=Timings()
            opener=measured_open(open,output,times)
            with opener(output/'fake.jsonl','w',encoding='utf-8') as stream:
                self.assertEqual(stream.write('synthetic\n'),10)
                stream.flush()
            self.assertEqual((output/'fake.jsonl').read_text(),'synthetic\n')
            self.assertEqual(times.operations['write']['calls'],1)
            self.assertEqual(times.operations['flush']['calls'],1)
            self.assertEqual(times.operations['close']['calls'],1)

    def test_unrelated_output_and_readers_are_not_wrapped(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); output=root/'output'; output.mkdir()
            times=Timings(); opener=measured_open(open,output,times)
            with opener(root/'stdout.txt','w') as stream:
                self.assertNotIsInstance(stream,TimedFile)
                stream.write('synthetic')
            (output/'input.txt').write_text('synthetic')
            with opener(output/'input.txt','r') as stream:
                self.assertNotIsInstance(stream,TimedFile)
            self.assertEqual(times.operations,{})

    def test_exception_is_preserved_and_timed(self):
        stream=io.StringIO(); stream.close()
        times=Timings()
        with self.assertRaises(ValueError): TimedFile(stream,times).write('synthetic')
        self.assertEqual(times.operations['write']['calls'],1)

    def test_failed_call_counts_one_histogram_bucket(self):
        times=Timings()
        with self.assertRaises(ZeroDivisionError): times.call('write',lambda:1/0)
        self.assertEqual(sum(times.operations['write']['buckets']),1)

    def test_zipapp_output_is_preserved_with_and_without_instrumentation(self):
        scratch = Path(__file__).resolve().parents[2] / 'data/scratch/QA-910/synthetic-profiler'
        scratch.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=scratch) as tmp:
            root = Path(tmp)
            generator = root / 'fake.pyz'
            with zipfile.ZipFile(generator, 'w') as archive:
                archive.writestr('__main__.py',
                    "import pathlib, sys\n"
                    "out = pathlib.Path(sys.argv[sys.argv.index('--out') + 1])\n"
                    "out.mkdir()\n"
                    "with (out / 'fake.jsonl').open('w') as stream:\n"
                    "    stream.write('synthetic\\n')\n"
                    "    stream.flush()\n"
                    "print('synthetic private stdout')\n")
            originals = (builtins.open, io.open, sys.argv)
            for plain in (False, True):
                prefix = root / ('plain' if plain else 'profile')
                report, captured, output = (prefix.with_suffix(s) for s in ('.json', '.out', '.logs'))
                args = ['--generator', str(generator), '--report', str(report), '--stdout', str(captured)]
                public = io.StringIO()
                with contextlib.redirect_stdout(public):
                    code = main(args + (['--plain'] if plain else []) +
                                ['--', '--out', str(output), '--workers', '1'])
                self.assertEqual(code, 0)
                self.assertEqual((builtins.open, io.open, sys.argv), originals)
                self.assertEqual((output / 'fake.jsonl').read_text(), 'synthetic\n')
                self.assertIn('synthetic private stdout', captured.read_text())
                self.assertNotIn('synthetic private stdout', public.getvalue())
                result = json.loads(report.read_text())
                self.assertEqual(result['instrumented'], not plain)
                self.assertEqual(result['operations'].get('write', {}).get('calls'), None if plain else 1)

    def test_failed_zipapp_restores_hooks_and_keeps_traceback_in_data(self):
        scratch = Path(__file__).resolve().parents[2] / 'data/scratch/QA-910/synthetic-profiler'
        scratch.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=scratch) as tmp:
            root = Path(tmp)
            generator = root / 'fake.pyz'
            with zipfile.ZipFile(generator, 'w') as archive:
                archive.writestr('__main__.py', "raise RuntimeError('synthetic private failure')\n")
            originals = (builtins.open, io.open, sys.argv)
            public = io.StringIO()
            with contextlib.redirect_stdout(public):
                code = main(['--generator', str(generator), '--report', str(root / 'report.json'),
                             '--stdout', str(root / 'stdout.txt'), '--',
                             '--out', str(root / 'logs'), '--workers', '1'])
            self.assertEqual(code, 1)
            self.assertEqual((builtins.open, io.open, sys.argv), originals)
            self.assertIn('synthetic private failure', (root / 'stdout.txt').read_text())
            self.assertNotIn('synthetic private failure', public.getvalue())
            self.assertEqual(json.loads((root / 'report.json').read_text())['exit_code'], 1)


if __name__=='__main__': unittest.main()

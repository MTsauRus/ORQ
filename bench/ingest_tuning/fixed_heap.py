"""Separate initial heap ergonomics from collector choice."""
import pathlib
import subprocess
import sys

HERE=pathlib.Path(__file__).resolve().parent
for gc in ['Serial','G1']:
    subprocess.run([sys.executable,'-u',str(HERE/'run.py'),
                    '--label',f'fixedheap-{gc.lower()}768-r32-b32',
                    '--heap','768','--initial-heap','768','--memory','1280m','--gc',gc,
                    '--requests','32','--bytes-mib','32','--clients','64',
                    '--warmup','20','--seconds','45'],check=True)

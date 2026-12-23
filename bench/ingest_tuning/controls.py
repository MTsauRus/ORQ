"""Unprofiled controls and final producer comparison, one service at a time."""
import pathlib
import subprocess
import sys

HERE=pathlib.Path(__file__).resolve().parent
cases=[
    ('control-serial384-r32-b32',384,'768m','Serial',16384),
    ('control-serial768-r32-b32',768,'1280m','Serial',16384),
    ('control-parallel768-r32-b32',768,'1280m','Parallel',16384),
    ('producer64k-g1-768-r32-b32',768,'1280m','G1',65536),
]
for label,heap,memory,gc,batch in cases:
    subprocess.run([sys.executable,'-u',str(HERE/'run.py'),'--label',label,
                    '--heap',str(heap),'--memory',memory,'--gc',gc,'--requests','32',
                    '--bytes-mib','32','--producer-batch',str(batch),'--clients','64',
                    '--warmup','20','--seconds','45'],check=True)

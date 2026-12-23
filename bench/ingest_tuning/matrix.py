"""Bounded sequential screening, preserving unrelated containers and all experiment volumes."""
import pathlib
import subprocess
import sys

HERE=pathlib.Path(__file__).resolve().parent
cases=[
    ('screen-serial384-r32-b32',384,'512m','Serial',32,32),
    ('screen-serial384-r64-b32',384,'512m','Serial',64,32),
    ('screen-serial384-r16-b32',384,'512m','Serial',16,32),
    ('screen-serial384-r8-b32',384,'512m','Serial',8,32),
    ('screen-g1-384-r32-b32',384,'768m','G1',32,32),
    ('screen-g1-768-r32-b32',768,'1280m','G1',32,32),
    ('screen-g1-768-r32-b64',768,'1280m','G1',32,64),
    ('screen-g1-768-r64-b64',768,'1280m','G1',64,64),
    ('screen-g1-768-r16-b32',768,'1280m','G1',16,32),
    ('screen-g1-1024-r32-b64',1024,'1536m','G1',32,64),
]
for label,heap,memory,gc,requests,byte_limit in cases:
    subprocess.run([sys.executable,'-u',str(HERE/'run.py'),'--label',label,
                    '--heap',str(heap),'--memory',memory,'--gc',gc,'--requests',str(requests),
                    '--bytes-mib',str(byte_limit),'--clients','64','--warmup','20','--seconds','45'],check=True)

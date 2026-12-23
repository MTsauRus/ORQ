"""Final paired comparisons: exactly equal body size and realistic ~16x gzip ratio."""
import pathlib
import subprocess
import sys

HERE=pathlib.Path(__file__).resolve().parent
cases=[
    ('paired-baseline',384,128,'Serial',0,16384),
    ('paired-g1-default',768,768,'G1',0,16384),
    ('paired-g1-region2',768,768,'G1',2,16384),
    ('paired-g1-region2-batch64',768,768,'G1',2,65536),
]
for label,heap,initial,gc,region,batch in cases:
    subprocess.run([sys.executable,'-u',str(HERE/'run.py'),'--label',label,
                    '--heap',str(heap),'--initial-heap',str(initial),'--memory','1280m',
                    '--gc',gc,'--region-mib',str(region),'--producer-batch',str(batch),
                    '--requests','32','--bytes-mib','32','--clients','64','--entropy','24',
                    '--warmup','15','--seconds','30'],check=True)

"""Publish numeric benchmark evidence only; keep payloads, logs and host metadata local."""
import json
import pathlib
import shutil

ROOT = pathlib.Path(__file__).resolve().parents[2]
SOURCE = ROOT / 'data/scratch/INGEST-TUNING-1102'
DEST = pathlib.Path(__file__).resolve().parent / 'results/2026-11-02'
DEST.mkdir(parents=True, exist_ok=True)
for case in sorted((SOURCE / 'results').iterdir()):
    if not (case / 'summary.json').exists():
        continue
    target = DEST / case.name
    target.mkdir(parents=True, exist_ok=True)
    for name in ['summary.json', 'configuration.json', 'excluded.json']:
        if (case / name).exists():
            shutil.copyfile(case / name, target / name)
for name in ['measurements.md', 'selection.json', 'backend-test-summary.json', 'source-revision.txt']:
    shutil.copyfile(SOURCE / name, DEST / name)
shutil.copyfile(SOURCE / 'results/baseline-384-32-32/jfr-summary.json', DEST / 'jfr-summary.json')
files = list(DEST.rglob('*'))
for p in files:
    if p.suffix == '.json':
        json.loads(p.read_text(encoding='utf-8'))
print(f'Published {sum(p.is_file() for p in files)} numeric evidence files to {DEST.relative_to(ROOT)}')

# /// script
# requires-python = ">=3.10"
# dependencies = ["psutil>=7.2,<8"]
# ///
"""BUF-307: compare immutable baseline/candidate JARs, same Kafka backlog, order ABBA."""
import argparse
import hashlib
import json
from pathlib import Path
import sys
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from bench.sim import drain_batches as drain


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, required=True)
    parser.add_argument('--baseline', type=Path, required=True)
    parser.add_argument('--candidate', type=Path, required=True)
    parser.add_argument('--runtime-image', default='qa910-backend-runtime:local')
    args = parser.parse_args()
    source = args.source.resolve(strict=True)
    if not source.is_dir() or not source.is_relative_to(ROOT / 'data'):
        parser.error('--source must be a completed log tree under data/')
    jars = {name: getattr(args, name).resolve(strict=True) for name in ('baseline', 'candidate')}
    hashes = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in jars.items()}
    if hashes['baseline'] == hashes['candidate']:
        parser.error('baseline and candidate must be distinct artifacts')
    count = drain.probe.source_counts(source)['lines']
    source_hash = drain.manifest(source)
    campaign = uuid.uuid4().hex[:8]
    report = ROOT / 'bench/results/buf307' / f'writers-{campaign}.json'
    report.parent.mkdir(parents=True, exist_ok=True)
    results = []
    print(json.dumps({'phase': 'start', 'campaign': campaign, 'jar_sha256': hashes}), flush=True)
    for i, name in enumerate(('baseline', 'candidate', 'candidate', 'baseline'), 1):
        result = drain.run_case(source, count, source_hash, f'buf307-{campaign}-{i}', 2000,
                                args.runtime_image, jars[name], content_digest=True)
        result.update(variant=name, jar_sha256=hashes[name])
        results.append(result)
        report.write_text(json.dumps(results, indent=2), encoding='utf-8')
        if len({r['stored_content_sha256'] for r in results}) != 1:
            raise RuntimeError('stored identity/raw/parsed content digest differs between runs')
    print(json.dumps({'phase': 'complete', 'report': str(report)}), flush=True)


if __name__ == '__main__':
    main()

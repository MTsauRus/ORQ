"""SRV-213: turn a prepared single-node input (lane-*.bin HTTP frames) into a codec corpus under data/.

The corpus holds original raw lines, so it must stay under data/ (confidential). Only counts are printed.

  python bench/store/srv213_real_corpus.py data/scratch/STO-403/single-node-inputs/five-million-20261030 \
      data/scratch/SRV-213/real-corpus.jsonl
"""
import json
import struct
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def main():
    source, target = Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve()
    data = (ROOT / "data").resolve()
    if not target.is_relative_to(data):
        raise SystemExit("output must stay under data/")
    target.parent.mkdir(parents=True, exist_ok=True)
    rows = 0
    with target.open("w", encoding="utf-8", newline="\n") as out:
        for lane in sorted(source.glob("lane-*.bin")):
            with lane.open("rb") as stream:
                while header := stream.read(8):
                    size, count = struct.unpack(">II", header)
                    for line in stream.read(size).splitlines():
                        if line.strip():
                            out.write(json.dumps(json.loads(line)["raw"], ensure_ascii=False) + "\n")
                            rows += 1
    print(json.dumps({"rows": rows}))


if __name__ == "__main__":
    main()

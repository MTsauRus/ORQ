"""Estimate output-buffer headroom from measured on-disk backlog growth, not source text size."""

import argparse
import json
import math


def estimate(limit_bytes, used_bytes, growth_bytes_per_second, free_disk_bytes=None):
    values=(limit_bytes, used_bytes, growth_bytes_per_second)
    if any(not math.isfinite(v) or v < 0 for v in values) or limit_bytes <= 0:
        raise ValueError("limit must be positive; usage/rate must be finite and nonnegative")
    if free_disk_bytes is not None and (not math.isfinite(free_disk_bytes) or free_disk_bytes < 0):
        raise ValueError("free disk must be finite and nonnegative")
    headroom=max(0,limit_bytes-used_bytes)
    if free_disk_bytes is not None:
        headroom=min(headroom,free_disk_bytes)
    return {"headroom_bytes": headroom,
            "estimated_seconds": headroom/growth_bytes_per_second if growth_bytes_per_second else None,
            "assumption": "constant measured disk-backlog growth; excludes source deletion, disk failure, chunk granularity and other writers"}


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--limit-bytes",type=int,default=1_000_000_000)
    ap.add_argument("--used-bytes",type=int,required=True)
    ap.add_argument("--growth-bytes-per-second",type=float,required=True)
    ap.add_argument("--free-disk-bytes",type=int)
    args=ap.parse_args()
    try:
        result=estimate(args.limit_bytes,args.used_bytes,args.growth_bytes_per_second,args.free_disk_bytes)
    except ValueError as exc:
        ap.error(str(exc))
    print(json.dumps(result,indent=2))


if __name__=="__main__":
    main()

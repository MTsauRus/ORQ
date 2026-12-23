"""Run registered checks (Python >=3.10). Use -- to forward options to one check."""

import argparse
import pathlib
import subprocess
import sys

REPO = pathlib.Path(__file__).resolve().parents[1]
CHECKS = {
    "budget": "bench/agent/test_buffer_budget.py",
    "agent": "bench/agent/check_collection.py",
    "metadata": "bench/agent/check_metadata.py",
    "buffer": "bench/agent/check_buffer.py",
    "buffer-limit": "bench/agent/check_buffer_limit.py",
    "prototype": "bench/prototype/smoke.py",
}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("checks", nargs="+", choices=[*CHECKS, "all"],
                    help="all runs registered defaults and requires a running prototype")
    values = sys.argv[1:]
    divider = values.index("--") if "--" in values else len(values)
    args = ap.parse_args(values[:divider])
    forwarded = values[divider+1:]
    selected = list(CHECKS) if "all" in args.checks else list(dict.fromkeys(args.checks))
    if forwarded and (len(selected) != 1 or "all" in args.checks):
        ap.error("forwarded options require exactly one named check")
    failed = []
    for name in selected:
        print(f"RUN {name}", flush=True)
        command = [sys.executable, str(REPO / CHECKS[name]), *forwarded]
        if subprocess.run(command, cwd=REPO).returncode:
            failed.append(name)
    print("RESULT " + ("FAIL: " + ", ".join(failed) if failed else "PASS"), flush=True)
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())

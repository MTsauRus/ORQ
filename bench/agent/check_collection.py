"""Short COL-101 check: real Fluent Bit, synthetic files, isolated HTTP sink.

No simulator, Kafka, database or third-party Python packages are required.
All generated files stay under data/. Only this run's Docker resources are removed.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import subprocess
import time
import uuid

REPO = pathlib.Path(__file__).resolve().parents[2]
MAIN = ("MAIN_A", "MAIN_B", "MAIN_C", "MAIN_D")
SIDE = ("SIDEA", "SIDEB", "SIDEC", "SIDED", "SIDEE")
DEVICE = "OHT-0001"


def docker(*args, check=True):
    result = subprocess.run(["docker", *args], capture_output=True, text=True,
                            encoding="utf-8", errors="replace", timeout=90)
    if check and result.returncode:
        raise RuntimeError(f"docker {args[0]}: {result.stderr.strip()}")
    return result


def mount(path, target, readonly=False):
    return f"type=bind,source={path.resolve()},target={target}" + (",readonly" if readonly else "")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--timeout", type=float, default=20, help="max wait per phase, seconds")
    args = ap.parse_args()
    if args.timeout <= 0:
        ap.error("timeout must be positive")
    run = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
    root = REPO / "data/scratch/COL-101" / run
    for name in ("runs", "capture", "db", "buffer"):
        (root / name).mkdir(parents=True)
    prefix = "oht-col101-" + run.lower()
    receiver, agent = prefix + "-sink", prefix + "-agent"
    expected = {}
    phases = []
    report = {"run": run, "scope": "Fluent Bit to HTTP only", "passed": False, "phases": phases}

    def snapshot():
        if (root / "capture/failed").exists():
            raise RuntimeError("HTTP sink rejected a request")
        rows = [row for path in sorted((root / "capture").glob("*.json"))
                for row in json.loads(path.read_text(encoding="utf-8"))]
        stored = {}
        for row in rows:
            key = (row["device_id"], row["source"], int(row["offset"]))
            dt.datetime.fromisoformat(row["collected_at"].replace("Z", "+00:00"))
            if key in stored:
                raise RuntimeError("duplicate identity in short collection check")
            stored[key] = row["raw"]
        if any(key not in expected or expected[key] != raw for key, raw in stored.items()):
            raise RuntimeError("unexpected device/source/offset or changed raw")
        return stored

    def verify(label, observe=False):
        started = time.monotonic()
        while True:
            stored = snapshot()
            elapsed = time.monotonic() - started
            if stored == expected and (not observe or elapsed >= 3):
                phases.append({"phase": label, "rows": len(stored), "seconds": round(elapsed, 3)})
                print(f"PASS {label}: {len(stored)} rows", flush=True)
                return
            if elapsed > args.timeout:
                raise RuntimeError(f"{label}: expected={len(expected)}, received={len(stored)}")
            time.sleep(0.2)

    def paths(hour):
        return ([f"MainLogger/{kind}/20261026_{hour:02d}_{kind}.jsonl" for kind in MAIN]
                + [f"SideLogger/{kind}_20261026_{hour:02d}.jsonl" for kind in SIDE])

    def append(hour, phase):
        for i, relative in enumerate(paths(hour)):
            rel = f"synthetic/{DEVICE}/{relative}"
            path = root / "runs" / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            offset = path.stat().st_size if path.exists() else 0
            raw = json.dumps({"time": "2026-10-26T01:00:00.123Z", "lvl": "INFO", "grp": "DEV",
                              "ev": "NOTES", "data": {"mth": "합성 시험 · 공백  두 칸", "phase": phase}},
                             ensure_ascii=False, separators=(",", ":"))
            with path.open("ab") as stream:
                stream.write(raw.encode("utf-8") + (b"\r\n" if i % 3 == 0 else b"\n"))
            expected[(DEVICE, "/logs/" + rel, offset)] = raw

    created_network = False
    try:
        # Fail before setup if Docker/images are unavailable. No implicit heavy image build/pull.
        docker("info", "--format", "{{.ServerVersion}}")
        for image in ("python:3.12-slim", "fluent/fluent-bit:5.2.0"):
            docker("image", "inspect", image)
        docker("network", "create", "--internal", prefix)
        created_network = True
        docker("run", "-d", "--name", receiver, "--network", prefix, "--network-alias", "capture",
               "--log-driver", "none", "--mount", mount(REPO / "bench/agent/capture.py", "/capture.py", True),
               "--mount", mount(root / "capture", "/out"), "python:3.12-slim", "python", "/capture.py", "/out")
        deadline = time.monotonic() + args.timeout
        while not (root / "capture/ready").exists():
            if time.monotonic() > deadline:
                raise RuntimeError("HTTP sink startup timeout")
            time.sleep(0.2)
        docker("run", "-d", "--name", agent, "--network", prefix, "--log-driver", "none",
               "-e", f"OHT_DEVICE_ID={DEVICE}", "-e", "OHT_INGEST_HOST=capture",
               "-e", "OHT_INGEST_PORT=8080", "-e", "OHT_AGENT_LOG_LEVEL=warn",
               "--mount", mount(root / "runs", "/logs", True), "--mount", mount(root / "db", "/fluent-bit/db"),
               "--mount", mount(root / "buffer", "/fluent-bit/buffer"),
               "--mount", mount(REPO / "agent/fluent-bit/fluent-bit.conf", "/fluent-bit/etc/fluent-bit.conf", True),
               "fluent/fluent-bit:5.2.0")
        verify("empty start", observe=True)
        append(10, "initial")
        verify("nine kinds")
        append(11, "next hour")
        verify("new hour files")
        append(10, "late append")
        verify("late append to previous hour")
        verify("no files for hour 12", observe=True)
        append(13, "resume after gap")
        verify("resume after empty hour")
        verify("settled", observe=True)
        if docker("inspect", "--format", "{{.State.Running}}", agent).stdout.strip() != "true":
            raise RuntimeError("agent stopped during check")
        report.update(passed=True, rows=len(expected), files=len(list((root / "runs").rglob("*.jsonl"))),
                      duplicates=0, raw_mismatch=0)
    except Exception as exc:
        report["error"] = str(exc)
        print(f"FAIL {exc}", flush=True)
    finally:
        # Resource names include a UUID; never stop/remove unrelated or user-managed resources.
        cleanup = []
        for name in (agent, receiver):
            result = docker("rm", "-f", name, check=False)
            if result.returncode and "No such container" not in result.stderr:
                cleanup.append(name)
        if created_network and docker("network", "rm", prefix, check=False).returncode:
            cleanup.append(prefix)
        if cleanup:
            report.update(passed=False, cleanup_failed=cleanup)
        (root / "result.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"RESULT {'PASS' if report['passed'] else 'FAIL'}: {root.relative_to(REPO)}/result.json", flush=True)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

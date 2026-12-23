"""Shared real-Fluent-Bit scenario support. Synthetic inputs and private HTTP captures stay in data/."""

from __future__ import annotations

import datetime as dt
import json
import pathlib
import subprocess
import time
import uuid

REPO = pathlib.Path(__file__).resolve().parents[2]
FIELDS = {"device_id", "source", "offset", "collected_at", "raw"}


def docker(*args, check=True):
    result = subprocess.run(["docker", *map(str, args)], capture_output=True, text=True,
                            encoding="utf-8", errors="replace", timeout=90)
    if check and result.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {result.stderr.strip()}")
    return result


def wait(check, label, timeout=45, interval=0.25):
    started = time.monotonic()
    while True:
        result = check()
        if result:
            return result
        if time.monotonic() - started >= timeout:
            raise RuntimeError(f"timeout: {label}")
        time.sleep(interval)


def mount(path, target, readonly=False):
    return f"type=bind,source={path.resolve()},target={target}" + (",readonly" if readonly else "")


class AgentRun:
    def __init__(self, requirement, config=None, device="OHT-0001"):
        run = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        self.root = REPO / "data/scratch" / requirement / run
        self.prefix = "oht-" + requirement.lower() + "-" + run.lower()
        self.agent, self.sink = self.prefix + "-agent", self.prefix + "-sink"
        self.config = config or REPO / "agent/fluent-bit/fluent-bit.conf"
        self.device = device
        self.expected, self.first_envelopes = {}, {}
        self.report = {"passed": False, "scope": "Fluent Bit to synthetic HTTP sink only", "phases": []}
        self.created = set()

    def __enter__(self):
        for name in ("runs", "capture", "db", "buffer"):
            (self.root / name).mkdir(parents=True, exist_ok=True)
        try:
            docker("info", "--format", "{{.ServerVersion}}")
            for name in ("python:3.12-slim", "fluent/fluent-bit:5.2.0"):
                docker("image", "inspect", name)
            docker("network", "create", "--internal", self.prefix)
            self.created.add(self.prefix)
            docker("run", "-d", "--name", self.sink, "--network", self.prefix,
                   "--network-alias", "capture", "--log-driver", "none",
                   "--mount", mount(REPO / "bench/agent/capture.py", "/capture.py", True),
                   "--mount", mount(self.root / "capture", "/out"),
                   "python:3.12-slim", "python", "/capture.py", "/out")
            self.created.add(self.sink)
            wait(lambda: (self.root / "capture/ready").exists(), "sink startup")
            self.start_agent()
            return self
        except BaseException:
            self.__exit__(*__import__("sys").exc_info())
            raise

    def start_agent(self):
        docker("run", "-d", "--name", self.agent, "--network", self.prefix,
               "--network-alias", "agent", "--log-driver", "none",
               "-e", f"OHT_DEVICE_ID={self.device}", "-e", "OHT_INGEST_HOST=capture",
               "-e", "OHT_INGEST_PORT=8080", "-e", "OHT_AGENT_LOG_LEVEL=warn",
               "--mount", mount(self.root / "runs", "/logs", True),
               "--mount", mount(self.root / "db", "/fluent-bit/db"),
               "--mount", mount(self.root / "buffer", "/fluent-bit/buffer"),
               "--mount", mount(self.config, "/fluent-bit/etc/fluent-bit.conf", True),
               "fluent/fluent-bit:5.2.0")
        self.created.add(self.agent)

    def control(self, mode, retry_after=None):
        path = self.root / "capture/control.json"
        temporary = path.with_suffix(".tmp")
        state = {"mode": mode} if retry_after is None else {"mode": mode, "retry_after": retry_after}
        temporary.write_text(json.dumps(state), encoding="utf-8")
        temporary.replace(path)

    def append(self, relative, raw, ending=b"\n", expected=True):
        path = self.root / "runs" / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        offset = path.stat().st_size if path.exists() else 0
        with path.open("ab") as stream:
            stream.write(raw.encode("utf-8") + ending)
        key = (relative.split("/")[1], "/logs/" + relative, offset)
        if expected:
            self.expected[key] = raw
        return key

    def requests(self):
        return [json.loads(p.read_text(encoding="utf-8"))
                for p in sorted((self.root / "capture/requests").glob("*.json"))]

    def snapshot(self):
        if (self.root / "capture/failed").exists():
            raise RuntimeError("sink rejected the envelope or HTTP contract")
        physical = [row for p in sorted((self.root / "capture").glob("[0-9]*.json"))
                    for row in json.loads(p.read_text(encoding="utf-8"))]
        unique = {}
        for row in physical:
            if set(row) != FIELDS or not isinstance(row["device_id"], str) or not isinstance(row["source"], str):
                raise RuntimeError("unexpected envelope fields or metadata types")
            if type(row["offset"]) is not int or row["offset"] < 0 or not isinstance(row["raw"], str):
                raise RuntimeError("offset/raw type mismatch")
            collected = dt.datetime.fromisoformat(row["collected_at"].replace("Z", "+00:00"))
            if collected.tzinfo is None or collected > dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=5):
                raise RuntimeError("invalid collected_at timezone or future timestamp")
            key = (row["device_id"], row["source"], row["offset"])
            if key not in self.expected or self.expected[key] != row["raw"]:
                raise RuntimeError("unexpected identity, byte offset, or raw")
            if key in self.first_envelopes and row != self.first_envelopes[key]:
                raise RuntimeError("retry changed the original envelope (including collected_at)")
            self.first_envelopes[key] = row
            unique[key] = row["raw"]
        self.report.update(unique=len(unique), physical=len(physical), duplicates=len(physical)-len(unique))
        return unique

    def verify(self, label, timeout=45):
        start = time.monotonic()
        wait(lambda: self.snapshot() == self.expected, label, timeout)
        phase = {"phase": label, "unique": len(self.expected), "seconds": round(time.monotonic()-start, 3)}
        self.report["phases"].append(phase)
        print(f"PASS {label}: {phase['unique']} unique", flush=True)

    def metrics(self):
        result = docker("exec", self.sink, "python", "-c",
                        "import urllib.request; print(urllib.request.urlopen('http://agent:2020/api/v1/metrics').read().decode())")
        return json.loads(result.stdout)

    def __exit__(self, exc_type, exc, traceback):
        if exc is not None:
            self.report["error"] = str(exc)
        cleanup = []
        for name in (self.agent, self.sink):
            if name in self.created:
                result = docker("rm", "-f", name, check=False)
                if result.returncode and "No such container" not in result.stderr:
                    cleanup.append(name)
        if self.prefix in self.created and docker("network", "rm", self.prefix, check=False).returncode:
            cleanup.append(self.prefix)
        if cleanup:
            self.report["cleanup_failed"] = cleanup
        self.report["passed"] = exc is None and not cleanup
        (self.root / "result.json").write_text(json.dumps(self.report, ensure_ascii=False, indent=2)+"\n", encoding="utf-8")
        print(f"RESULT {'PASS' if self.report['passed'] else 'FAIL'}: {self.root.relative_to(REPO)}/result.json", flush=True)
        if cleanup and exc is None:
            raise RuntimeError("test-resource cleanup failed")

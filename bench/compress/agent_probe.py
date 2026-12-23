"""BUF-301 에이전트 표본 — Fluent Bit 컨테이너 옆에서 그 프로세스의 CPU · 메모리 · 네트워크 · 출력 메트릭을 한 번 읽는다.

에이전트 이미지에는 셸이 없어서, 같은 PID · 네트워크 공간을 공유하는 옆 컨테이너로 읽는다:

    docker run --rm --pid container:<에이전트> --network container:<에이전트> -v <bench/compress>:/b:ro \
        python:3.13-slim python /b/agent_probe.py

- CPU: /proc/1/stat의 utime + stime(클록 틱, 보통 100/초). PID 1이 fluent-bit이다.
- 네트워크: /proc/net/dev의 eth0 송수신 바이트 · 패킷(HTTP 헤더 · TCP/IP 포함, 수신 서버와의 왕복 전부).
  표본을 읽는 이 스크립트는 루프백(127.0.0.1:2020)만 쓰므로 eth0에 섞이지 않는다.
- Fluent Bit: /api/v2/metrics/prometheus 중 출력(http.0) · 저장 관련 값.
출력은 JSON 한 줄. 원문은 읽지 않는다.
"""

from __future__ import annotations

import json
import os
import re
import time
import urllib.request

FB_KEYS = (
    "fluentbit_output_proc_records_total",
    "fluentbit_output_proc_bytes_total",
    "fluentbit_output_errors_total",
    "fluentbit_output_retries_total",
    "fluentbit_output_retries_failed_total",
    "fluentbit_output_dropped_records_total",
    "fluentbit_output_retried_records_total",
    "fluentbit_output_latency_seconds_sum",
    "fluentbit_output_latency_seconds_count",
    "fluentbit_output_latency_seconds_bucket",
    "fluentbit_input_records_total",
    "fluentbit_input_bytes_total",
    "fluentbit_storage_chunks",
    "fluentbit_storage_fs_chunks",
    "fluentbit_storage_fs_chunks_up",
    "fluentbit_storage_fs_chunks_down",
)


def proc() -> dict:
    with open("/proc/1/stat") as f:
        raw = f.read()
    fields = raw[raw.rindex(")") + 2:].split()  # comm에 공백이 있어도 안전하게
    out = {"comm": raw[raw.index("(") + 1:raw.rindex(")")],
           "utime": int(fields[11]), "stime": int(fields[12]), "clk_tck": os.sysconf("SC_CLK_TCK")}
    with open("/proc/1/status") as f:
        for line in f:
            if line.startswith(("VmRSS:", "VmHWM:")):
                out[line.split(":")[0].lower()] = int(line.split()[1]) * 1024
    return out


def net() -> dict:
    with open("/proc/net/dev") as f:
        for line in f:
            if line.strip().startswith("eth0:"):
                v = line.split(":", 1)[1].split()
                return {"rx_bytes": int(v[0]), "rx_packets": int(v[1]), "tx_bytes": int(v[8]), "tx_packets": int(v[9])}
    return {}


def fluentbit() -> dict:
    try:
        text = urllib.request.urlopen("http://127.0.0.1:2020/api/v2/metrics/prometheus", timeout=5).read().decode()
    except OSError as e:
        return {"error": type(e).__name__}
    out: dict = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        m = re.match(r"^([a-z_]+)(\{[^}]*\})?\s+(\S+)$", line)
        if not m or m.group(1) not in FB_KEYS:
            continue
        name, labels, value = m.group(1), m.group(2) or "", float(m.group(3))
        if name == "fluentbit_output_latency_seconds_bucket":
            le = re.search(r'le="([^"]+)"', labels).group(1)
            out.setdefault("latency_buckets", {})[le] = value
        else:
            out[name.removeprefix("fluentbit_")] = out.get(name.removeprefix("fluentbit_"), 0) + value
    return out


if __name__ == "__main__":
    print(json.dumps({"t": time.time(), "proc": proc(), "net": net(), "fluentbit": fluentbit()}))

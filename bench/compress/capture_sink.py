"""BUF-301 요청 캡처 수신기 — Fluent Bit HTTP 출력이 실제로 보내는 묶음을 받아 크기를 남긴다.

수집 서버 대신 에이전트의 목적지로 둔다. 요청마다 받은 시각 · 인코딩 · 전송 바이트 · 해제 후 바이트 · 줄 수를
JSON 한 줄로 --log에 쓰고, --save-dir를 주면 해제 후 본문을 req-NNNNNN.ndjson으로 저장한다(오프라인 분석 입력).
본문에는 원문이 들어 있으므로 --save-dir · --log는 data/scratch/ 아래로만 지정한다(대외비 §0).
응답은 항상 200 {"accepted": 줄 수}다. 응답 코드를 바꾸는 시험은 하지 않는다.

    python bench/compress/capture_sink.py --port 8080 --log /scratch/capture/requests.jsonl --save-dir /scratch/capture/bodies
"""

from __future__ import annotations

import argparse
import gzip
import json
import pathlib
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--log", required=True, help="요청 크기 기록(JSON lines). data/scratch 아래")
    ap.add_argument("--save-dir", help="해제 후 본문 저장 폴더. data/scratch 아래")
    args = ap.parse_args()
    log_path = pathlib.Path(args.log)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    save = pathlib.Path(args.save_dir) if args.save_dir else None
    if save:
        save.mkdir(parents=True, exist_ok=True)
    lock = threading.Lock()
    state = {"n": 0}
    log = log_path.open("a", encoding="utf-8")

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self) -> None:  # noqa: N802
            t = time.time()
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            enc = self.headers.get("Content-Encoding")
            plain = gzip.decompress(body) if enc == "gzip" else body
            lines = sum(1 for ln in plain.split(b"\n") if ln.strip())
            with lock:
                state["n"] += 1
                n = state["n"]
                if save:
                    (save / f"req-{n:06d}.ndjson").write_bytes(plain)
                log.write(json.dumps({"n": n, "t": round(t, 3), "encoding": enc or "identity",
                                      "wire": len(body), "inflated": len(plain), "lines": lines}) + "\n")
                log.flush()
            resp = json.dumps({"accepted": lines}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

        def log_message(self, fmt: str, *a: object) -> None:
            pass

    ThreadingHTTPServer(("0.0.0.0", args.port), Handler).serve_forever()


if __name__ == "__main__":
    main()

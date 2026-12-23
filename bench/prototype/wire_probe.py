"""OPS-809 Fluent Bit wire 확인용 캡처 서버.

Fluent Bit HTTP 출력이 실제로 보내는 헤더 · body를 파일로 남긴다. 입력은 합성 줄만 쓴다.
캡처 폴더는 data/scratch/OPS-809/ 아래로 지정한다(원문이 섞일 수 있는 실행물은 data 밖에 두지 않는다).

    python bench/prototype/wire_probe.py --port 18999 --out data/scratch/OPS-809/probe/capture
"""

import argparse
import json
import pathlib
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=18999)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    lock = threading.Lock()
    counter = {"n": 0}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            with lock:
                counter["n"] += 1
                n = counter["n"]
            (out / f"req-{n:04d}.body").write_bytes(body)
            (out / f"req-{n:04d}.headers.json").write_text(
                json.dumps({"path": self.path, "headers": dict(self.headers.items())}, indent=2),
                encoding="utf-8",
            )
            lines = [ln for ln in body.split(b"\n") if ln.strip()]
            resp = json.dumps({"accepted": len(lines)}).encode()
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

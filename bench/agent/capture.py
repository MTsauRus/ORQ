"""Private local NDJSON sink (artifacts must remain under data/) with a local fault-control file; standard library only."""

import datetime as dt
import json
import pathlib
import socket
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer


def main():
    out = pathlib.Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    (out / "requests").mkdir(exist_ok=True)
    counter, dropped = 0, False

    def save(path, value):
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
        temporary.replace(path)

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            nonlocal counter, dropped
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if self.path != "/api/v1/logs" or not 0 < length <= 8 * 1024 * 1024:
                    raise ValueError("invalid request")
                body = self.rfile.read(length)
                rows = [json.loads(line) for line in body.splitlines() if line.strip()]
                if len(body) != length or not rows:
                    raise ValueError("incomplete or empty request")
                if self.headers.get("Content-Encoding", "identity").lower() != "identity":
                    raise ValueError("basic checks expect no compression")
                if self.headers.get("Content-Type", "").split(";")[0].lower() != "application/x-ndjson":
                    raise ValueError("expected NDJSON content type")
                control = out / "control.json"
                state = json.loads(control.read_text()) if control.exists() else {}
                mode = state.get("mode", "ok")
                counter += 1
                save(out / "requests" / f"{counter:05d}.json", {
                    "mode": mode, "bytes": length, "rows": rows,
                    "content_type": self.headers.get("Content-Type"),
                    "encoding": self.headers.get("Content-Encoding", "identity"),
                    "received_at": dt.datetime.now(dt.timezone.utc).isoformat(),
                })
                if mode == "503":
                    self.send_response(503)
                    # Like the ingest server (INGEST_BUSY 2 s, KAFKA_UNAVAILABLE 5 s). Fluent Bit 5.2.0 throttles on it.
                    if state.get("retry_after"):
                        self.send_header("Retry-After", str(state["retry_after"]))
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                save(out / f"{counter:05d}.json", rows)
                if mode == "drop_once" and not dropped:
                    dropped = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                    self.connection.close()
                    return
                self.send_response(200)
                response = json.dumps({"accepted": len(rows)}).encode()
            except (ValueError, OSError):
                (out / "failed").touch()
                self.send_response(400)
                response = b'{}'
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)

        def log_message(self, *_):
            pass

    server = HTTPServer(("0.0.0.0", 8080), Handler)
    (out / "ready").touch()
    server.serve_forever()


if __name__ == "__main__":
    main()

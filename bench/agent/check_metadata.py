"""COL-103 metadata, byte offsets, partial lines, and unchanged envelopes after a lost HTTP ACK."""

import datetime as dt
import json
import time

from scenario import AgentRun, wait


def main():
    with AgentRun("COL-103") as run:
        relative = "synthetic/OHT-0001/SideLogger/SIDEA_20261026_10.jsonl"
        before = dt.datetime.now(dt.timezone.utc)
        rows = ['  {"msg":"가나다 · 😀","n":1}  ',
                json.dumps({"msg": "escaped\nnewline", "tab": "\t"}, ensure_ascii=False),
                '{"broken": invalid but raw is kept}']
        keys = [run.append(relative, raw, b"\r\n" if i==0 else b"\n") for i, raw in enumerate(rows)]
        run.verify("UTF-8 and CRLF byte offsets, raw whitespace and malformed raw preserved")
        assert [k[2] for k in keys] == [0, len(rows[0].encode())+2, len(rows[0].encode())+len(rows[1].encode())+3]
        assert all(dt.datetime.fromisoformat(e["collected_at"].replace("Z", "+00:00")) >= before
                   for e in run.first_envelopes.values())

        partial = '{"msg":"partial 한글"}'
        key = run.append(relative, partial, ending=b"", expected=False)
        time.sleep(3)
        assert run.snapshot() == run.expected, "incomplete line was emitted before newline"
        path = run.root / "runs" / relative
        with path.open("ab") as stream:
            stream.write(b"\n")
        run.expected[key] = partial
        run.verify("partial last line emitted only after newline")

        run.control("drop_once")
        retry_key = run.append(relative, '{"msg":"synthetic lost ACK"}')
        run.verify("sink accepted record before dropping HTTP response")
        wait(lambda: len([r for request in run.requests() for r in request["rows"]
                          if r["source"]==retry_key[1] and r["offset"]==retry_key[2]]) >= 2,
             "HTTP response loss retry", timeout=45)
        def accepted_retry():
            run.snapshot()
            return run.report["duplicates"] >= 1
        wait(accepted_retry, "accepted duplicate visible after retry", timeout=10)
        run.verify("all five envelope fields unchanged on retransmission")
        run.report.update(raw_mismatch=0, fields=sorted(run.first_envelopes[retry_key]),
                          retry_collected_at_unchanged=True, partial_line_held=True)


if __name__ == "__main__":
    main()

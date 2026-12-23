"""SRV-213: compare Java and Rust codec_check outputs line by line.

  python bench/store/srv213_codec_compare.py JAVA.jsonl RUST.jsonl CORPUS.jsonl [--private]

--private (real data): print only counts, line numbers and field names, never values.
"""
import collections
import json
import sys

FIELDS = ["parse_status", "parse_error", "event_time", "level", "group", "name", "data_json", "shape", "failure_reason"]
JAVA_NONDETERMINISTIC = {"INVALID_PROMOTED_NODE", "INVALID_PROMOTED_STRING"}


def main():
    java, rust, corpus = sys.argv[1:4]
    private = "--private" in sys.argv
    with open(java, encoding="utf-8") as a, open(rust, encoding="utf-8") as b, open(corpus, encoding="utf-8") as c:
        rows = list(zip(a, b, c))
    total, same, explained = len(rows), 0, 0
    diffs = collections.Counter()
    reasons = collections.Counter()
    examples = []
    for n, (ja, ra, cl) in enumerate(rows, 1):
        j, r = json.loads(ja), json.loads(ra)
        reasons[(j[8] or "OK", r[8] or "OK")] += 1
        if j == r:
            same += 1
            continue
        fields = [FIELDS[i] for i in range(len(FIELDS)) if j[i] != r[i]]
        # Java checks promoted keys in Map.of iteration order (unspecified per JVM run): two invalid keys may
        # report either reason. Accept only that swap.
        if fields == ["failure_reason"] and {j[8], r[8]} <= JAVA_NONDETERMINISTIC:
            explained += 1
            continue
        diffs[tuple(fields)] += 1
        if len(examples) < 15:
            examples.append((n, fields, None if private else (json.loads(cl), j, r)))
    print(json.dumps({"lines": total, "identical": same, "explained_java_order": explained,
                      "different": total - same - explained,
                      "different_by_fields": {",".join(k): v for k, v in diffs.items()}}, ensure_ascii=False))
    print("outcomes (java, rust):", {f"{k[0]}|{k[1]}": v for k, v in reasons.most_common(40)})
    for e in examples:
        print("line", e[0], "fields", e[1], "" if private else json.dumps(e[2], ensure_ascii=False))
    sys.exit(1 if total - same - explained else 0)


if __name__ == "__main__":
    main()

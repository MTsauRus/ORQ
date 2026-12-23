"""SRV-213: synthetic raw-line corpus for the Java/Rust codec differential check. Every line is invented.

Each output line is a JSON string literal holding one raw log line (so raws keep \\r and odd bytes intact).
Run:  python bench/store/srv213_codec_corpus.py --out bench/results/SRV-213/codec-corpus.jsonl --random 20000
"""
import argparse
import json
import random
from pathlib import Path

TIME = '"2030-01-01T00:00:00.007Z"'
PROMOTED = ["mth", "result", "err", "reason", "carrier_id", "carrier", "port_id", "node", "name"]
WORDS = ["load", "move", "합성", "sensor", "😀", "a b", "", "x/y", "-0", "fail", "ok", "TEST-C"]


def raw(data, *, time=TIME, lvl='"INFO"', grp='"DEV"', ev='"NOTES"', order=None, extra=None, ws=""):
    fields = {"time": time, "lvl": lvl, "grp": grp, "ev": ev, "data": data}
    keys = order or ["time", "lvl", "grp", "ev", "data"]
    parts = [f'{ws}"{k}"{ws}:{ws}{fields[k]}' for k in keys if fields.get(k) is not None]
    if extra:
        parts.insert(2, extra)
    return "{" + ",".join(parts) + ws + "}"


def edge_cases():
    d = []
    add = d.append
    # Java LogBodyCodecTest / NormalizedLineParserTest shapes
    add(raw('{"mth":"Load","result":"fail","err":"E","reason":"r","carrier_id":"C","carrier":"C","port_id":"P","node":17,"name":"n","phase":"end"}'))
    add(raw('{"values":[3758140109,1.0,-0.0,0.0001,1e-05,10000000.0,1.5e+16,5e-324]}'))
    add(raw('{"message":"한글 😀 / \\"quote\\" \\\\path\\n\\t\\u001b","key\\"quoted":"value","literal":"-0"}'))
    add(raw('{"emptyArray":[],"emptyObject":{},"single":[""],"strings":["a","b"],"nested":[{"a":null},["x",2,true,false],[]],"nil":null}'))
    add(raw('{"numeric":[1,true,false],"strings":["x",true,false]}'))
    add(raw('{"v":[-0.0,-0.0],"message":"\\"-0\\"\\\\-0"}'))
    add(raw('{"mth":null,"result":null,"node":null,"carrier":null,"carrier_id":"TEST-C","nil":null,"empty":{},"array":[]}'))
    add('{ "data":{"z":1,"a":"ok"},"ev":"NOTES","grp":"DEV","lvl":"INFO","time":"2030-01-01T00:00:00.007Z"}')
    add(raw('{"min":-9223372036854775808,"max":18446744073709551615}'))
    for bad in ['{"x":18446744073709551616}', '{"x":-9223372036854775809}', '{"x":[9007199254740993,1.0]}',
                '{"x":[[9007199254740993],[1.5]]}', '{"x":[{"n":9007199254740993},{"n":1.5}]}',
                '{"carrier":"a","carrier_id":"b"}', '{"carrier":"a","carrier_id":"a"}', '{"node":2147483648}',
                '{"node":-2147483648}', '{"node":1.0}', '{"node":"1"}', '{"mth":123}', '{"result":false}',
                '{"x":1.00}', '{"x":1E-5}', '{"x":-0}', '{"x":"\\u0061"}', '{"x":"\\/"}', '{"x":1,"x":2}',
                '{"a.b":1}', '{"":1}', '{"\\ud800":1}', '{"k":"\\udc00"}', '{"k":"a\\ud800b"}',
                '{"k":"\\ud83d\\ude00"}', '{"k":"\\u00e9"}', '{"k":"\\u001F"}', '{"k":"\\u001f"}',
                '{"x":1e400}', '{"x":-1e400}', '{"x":1e-400}', '{"x":0.1}', '{"x":100.0}', '{"x":1e16}',
                '{"x":1e+16}', '{"x":12345678901234567890}', '{"x":[1,1.5]}', '{"x":[9007199254740992]}',
                '{"x":[9007199254740991,0.5]}', '{"x":true}', '{"x":[true]}', '{"x":[""]}', '{"x":["a"]}',
                '{"x":[[]]}', '{"x":[{}]}', '{"x":{"y":{"z":[1,{"w":"v"}]}}}', '{ "x" : 1 , "y" : [ 1 , 2 ] }',
                '{"x":\t1}', '{"x":"a\\tb"}', '{"x":"\\b\\f"}']:
        add(raw(bad))
    add(raw('{"a":' + "[" * 126 + "1" + "]" * 126 + '}'))
    add(raw('{"a":' + "[" * 127 + "1" + "]" * 127 + '}'))
    add(raw('{"a":' + "[" * 128 + "1" + "]" * 128 + '}'))
    add(raw('{"a":' + "[" * 499 + "]" * 499 + '}'))
    # root / time variants
    for t in ['"2030-01-01T00:00:00.007000Z"', '"2030-01-01T00:00:00Z"', '"2030-01-01T09:00:00.007+09:00"',
              '"2030-01-01T00:00Z"', '"2030-01-01 00:00:00"', '"bad"', '1', 'null']:
        add(raw('{"k":"v"}', time=t))
    add(raw('{"k":"v"}', lvl='5'))
    add(raw('{"k":"v"}', lvl='null'))
    add(raw('{"k":"v"}', extra='"extra":"secret"'))
    add(raw('{"k":"v"}', ws=" "))
    add(raw('[1]'))
    add(raw('"s"'))
    add(raw(None))
    add(raw('{"k":"v"}', order=["ev", "grp", "lvl", "time", "data"]))
    add(raw('{"k":"v"}') + " {}")
    add(raw('{"k":"v"}') + " x")
    add(raw('{"k":"v"}') + " 5")
    add(raw('{"k":"v"}').replace('"lvl":"INFO"', '"lvl":"INFO","lvl":"WARN"'))
    add(raw('{"k":"v"}').replace('"data":', '"data":{"a":1},"data":'))
    for s in ["{broken", "", "[1,2]", "123", "tru", "null", " ", '{"a":1', '{"a":"\\x"}', '{"a":01}']:
        add(s)
    return d


def rnd_string(r):
    pieces = []
    for _ in range(r.randint(0, 4)):
        k = r.random()
        if k < 0.5:
            pieces.append(r.choice(WORDS))
        elif k < 0.6:
            pieces.append(r.choice(['\\n', '\\t', '\\r', '\\"', '\\\\', '\\/', '\\b', '\\f']))
        elif k < 0.7:
            pieces.append(f'\\u{r.randint(0, 0x7f):04{r.choice("xX")}}')
        elif k < 0.75:
            pieces.append(f'\\u{r.randint(0xd800, 0xdfff):04x}')
        elif k < 0.8:
            pieces.append('\\ud83d\\ude00')
        else:
            pieces.append(chr(r.randint(0x20, 0x7e)).replace('"', 'q').replace('\\', 'b'))
    return '"' + "".join(pieces) + '"'


def rnd_number(r):
    k = r.random()
    if k < 0.3:
        return str(r.randint(-1000, 1000))
    if k < 0.4:
        return str(r.choice([0, -0, 2**31 - 1, -2**31, 2**31, 2**53 - 1, 2**53, -2**53, 2**63 - 1, -2**63,
                             2**63, 2**64 - 1, 2**64, -2**63 - 1]))
    if k < 0.75:
        return repr(r.choice([r.uniform(-1e6, 1e6), r.uniform(-1, 1), 10 ** r.randint(-8, 20) * r.random(),
                              float(r.randint(-100, 100)), -0.0, 5e-324, 1e16, 1.5e300]))
    return r.choice(["1.50", "1E5", "1e5", "0.10", "-0", "1.0e0", "2.5E-3", "100", "1e+2", "-0.0", "0.0001"])


def rnd_value(r, depth):
    k = r.random()
    if depth > 4 or k < 0.3:
        return rnd_string(r)
    if k < 0.55:
        return rnd_number(r)
    if k < 0.62:
        return r.choice(["true", "false", "null"])
    if k < 0.82:
        return "[" + ",".join(rnd_value(r, depth + 1) for _ in range(r.randint(0, 4))) + "]"
    return rnd_object(r, depth + 1)


def rnd_key(r):
    k = r.random()
    if k < 0.15:
        return '"' + r.choice(PROMOTED) + '"'
    if k < 0.18:
        return r.choice(['"a.b"', '""', '"k\\"q"', '"\\u006b"', '"키"', '"\\ud800"'])
    return f'"k{r.randint(0, 30)}"'


def rnd_object(r, depth):
    keys = [rnd_key(r) for _ in range(r.randint(0, 5))]
    sep = r.choice([":", ":", " : "])
    comma = r.choice([",", ",", " , "])
    return "{" + comma.join(f"{k}{sep}{rnd_value(r, depth)}" for k in keys) + "}"


def promoted_typed(r):
    """Data objects whose promoted keys mostly have valid types, so many rows reach the restore check."""
    parts = []
    for key in r.sample(PROMOTED, r.randint(0, 5)):
        if key == "node":
            v = r.choice([str(r.randint(-5, 5000)), "null", "2147483647", "1.5", '"7"'])
        else:
            v = r.choice([rnd_string(r), "null", rnd_string(r), "12"])
        parts.append(f'"{key}":{v}')
    parts += [f'"m{i}":{rnd_value(r, 1)}' for i in range(r.randint(0, 4))]
    r.shuffle(parts)
    return "{" + ",".join(parts) + "}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--random", type=int, default=20000)
    ap.add_argument("--seed", type=int, default=20261030)
    a = ap.parse_args()
    r = random.Random(a.seed)
    lines = edge_cases()
    for i in range(a.random):
        data = rnd_object(r, 1) if i % 2 else promoted_typed(r)
        if r.random() < 0.05:
            data = data[: r.randint(0, len(data))]  # truncated / malformed
        lines.append(raw(data, ws=r.choice(["", "", " "])))
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8", newline="\n") as f:
        for line in lines:
            f.write(json.dumps(line, ensure_ascii=False) + "\n")
    print(json.dumps({"lines": len(lines), "out": str(out)}))


if __name__ == "__main__":
    main()

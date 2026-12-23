"""BUF-304 파일 기준 노이즈 비중 측정.

시뮬레이터 실행 폴더(<run>/<장비>/... .jsonl)를 읽어 규칙(noise-rules.json)으로 줄마다 분류하고
분류 · 종류별 줄 수 · 원문 바이트 · zstd 압축 후 바이트, 대기 구간, 시간대별 비중, 규칙 밖 고빈도 종류를 낸다.
결과 JSON에는 건수 · 크기 같은 숫자와 이벤트 종류 이름만 들어간다(원문 줄 없음, 대외비 §0).

  python measure.py --run-dir /runs/peak-10v-1h --rules /rules/noise-rules.json --out /out/m1.json \
      --label M1 --condition "peak 10대 1시간 seed 304"

zstd(파이썬 3.14 표준 compression.zstd)가 없으면 압축 후 바이트는 null.
"""

import argparse
import collections
import json
import os
import statistics
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from noise_rules import NONE, PERIODIC, REPEAT, Rules, iso_ms, parse_line, split_episodes  # noqa: E402

try:
    from compression import zstd
except ImportError:  # 3.13 이하
    zstd = None

CLASSES = (NONE, PERIODIC, REPEAT)
CANDIDATE_SHARE = 0.001  # 규칙 근거와 같은 0.1%


def jsonl_files(run_dir):
    """(장비, 실행 폴더 기준 상대 경로, 절대 경로)를 장비 → 경로 순으로. 저장 정렬 키(device, source, offset)와 같은 순서."""
    out = []
    for dev in sorted(os.listdir(run_dir)):
        d = os.path.join(run_dir, dev)
        if not os.path.isdir(d):
            continue
        for root, _, files in os.walk(d):
            for f in files:
                if f.endswith('.jsonl'):
                    p = os.path.join(root, f)
                    out.append((dev, os.path.relpath(p, run_dir).replace(os.sep, '/'), p))
    out.sort(key=lambda x: (x[0], x[1]))
    return out


def logger_of(rel):
    """<장비>/<계열>/MAIN_A/... → MAIN_A, <장비>/<계열>/SIDEA_2026....jsonl → SIDEA (폴더 이름은 보지 않음)"""
    parts = rel.split('/')
    return parts[2] if len(parts) >= 4 else parts[-1].split('_')[0]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--run-dir', required=True)
    ap.add_argument('--rules', required=True)
    ap.add_argument('--out', required=True)
    ap.add_argument('--label', required=True)
    ap.add_argument('--condition', required=True, help='입력 조건(버전 · 프로파일 · 대수 · 기간 · seed)')
    ap.add_argument('--zstd-level', type=int, default=3)
    a = ap.parse_args()

    rules = Rules(a.rules)
    t0 = time.time()
    lines = collections.Counter()
    raw_bytes = collections.Counter()  # 줄바꿈 제외 = ClickHouse length(raw)
    file_bytes = 0
    by_type = collections.Counter()
    by_type_bytes = collections.Counter()
    by_hour = collections.defaultdict(collections.Counter)
    per_dev_hour = collections.defaultdict(lambda: collections.defaultdict(collections.Counter))
    episode_times = collections.defaultdict(lambda: collections.defaultdict(list))  # (rule idx, 장비) → {키: [ms]}
    comp = {c: zstd.ZstdCompressor(level=a.zstd_level) for c in CLASSES} if zstd else None
    comp_bytes = collections.Counter()
    invalid = 0
    devices = set()
    t_min = t_max = None

    by_logger = collections.defaultdict(collections.Counter)  # 로거(파일 종류) → 줄 · 바이트 · 노이즈 줄

    for dev, rel, path in jsonl_files(a.run_dir):
        devices.add(dev)
        logger = logger_of(rel)
        with open(path, 'rb') as fh:
            for line in fh:
                file_bytes += len(line)
                by_logger[logger]['lines'] += 1
                by_logger[logger]['file_bytes'] += len(line)
                raw = line[:-1] if line.endswith(b'\n') else line
                rec = parse_line(raw)
                cls, rule = rules.classify(rec)
                lines[cls] += 1
                raw_bytes[cls] += len(raw)
                if cls != NONE:
                    by_logger[logger]['noise_lines'] += 1
                if rec is None:
                    invalid += 1
                    key = ('(INVALID)', '', '')
                    hour = '(INVALID)'
                else:
                    key = (rec['grp'] + '/' + rec['ev'], rec['lvl'], cls)
                    hour = rec['time'][:13]
                    ms = iso_ms(rec['time'])
                    t_min = ms if t_min is None or ms < t_min else t_min
                    t_max = ms if t_max is None or ms > t_max else t_max
                    if rule is not None and rule['episode']:
                        ep = rule['episode']
                        k = json.dumps(rec['data'].get(ep['key']), separators=(',', ':')) \
                            if isinstance(rec['data'], dict) and ep['key'] in rec['data'] else ''
                        episode_times[(rules.rules.index(rule), dev)][k].append(ms)
                by_type[key] += 1
                by_type_bytes[key] += len(raw)
                by_hour[hour][cls] += 1
                per_dev_hour[dev][hour][cls] += 1
                if comp:
                    comp_bytes[cls] += len(comp[cls].compress(line))
    if comp:
        for c in CLASSES:
            comp_bytes[c] += len(comp[c].flush())

    total = sum(lines.values())
    total_raw = sum(raw_bytes.values())
    total_comp = sum(comp_bytes.values()) if comp else None

    def share(n, d):
        return round(n / d, 6) if d else None

    episodes = []
    for idx, r in enumerate(rules.rules):
        if not r['episode']:
            continue
        eps = []
        per_dev = {}
        for (ridx, dev), keyed in episode_times.items():
            if ridx != idx:
                continue
            e = split_episodes(keyed, r['episode']['maxGapMs'])
            per_dev[dev] = {'episodes': len(e), 'longest_ms': max(x[1] for x in e)}
            eps.extend(e)
        if not eps:
            episodes.append({'rule': idx, 'class': r['class'], 'episodes': 0})
            continue
        durs = sorted(x[1] for x in eps)
        cnts = sorted(x[0] for x in eps)
        episodes.append({
            'rule': idx, 'class': r['class'], 'events': ['/'.join(e) for e in r['events_list']],
            'key': r['episode']['key'], 'max_gap_ms': r['episode']['maxGapMs'],
            'episodes': len(eps), 'lines': sum(cnts),
            'lines_per_episode_median': statistics.median(cnts), 'lines_per_episode_max': cnts[-1],
            'duration_ms_median': statistics.median(durs), 'duration_ms_p90': durs[int(len(durs) * 0.9)],
            'duration_ms_max': durs[-1], 'per_device': per_dev,
        })

    types = []
    for (ev, lvl, cls), n in sorted(by_type.items(), key=lambda x: -x[1]):
        types.append({'event': ev, 'level': lvl, 'class': cls, 'lines': n, 'line_share': share(n, total),
                      'raw_bytes': by_type_bytes[(ev, lvl, cls)],
                      'byte_share': share(by_type_bytes[(ev, lvl, cls)], total_raw)})
    candidates = [t for t in types if t['class'] == NONE and t['line_share'] and t['line_share'] >= CANDIDATE_SHARE]

    hours = []
    for h in sorted(by_hour):
        c = by_hour[h]
        n = sum(c.values())
        hours.append({'hour_utc': h, 'lines': n, **{c_: c[c_] for c_ in CLASSES},
                      'noise_share': share(c[PERIODIC] + c[REPEAT], n)})

    result = {
        'label': a.label,
        'condition': a.condition,
        'rules_version': rules.version,
        'measured_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'elapsed_s': round(time.time() - t0, 1),
        'devices': len(devices),
        'event_time_min_ms': t_min, 'event_time_max_ms': t_max,
        'span_s': round((t_max - t_min) / 1000, 1) if t_min is not None else None,
        'lines': total, 'invalid_lines': invalid,
        'raw_bytes': total_raw, 'file_bytes': file_bytes,
        'zstd_level': a.zstd_level if comp else None, 'zstd_bytes': total_comp,
        'lines_per_device_s': round(total / len(devices) / ((t_max - t_min) / 1000), 2)
        if devices and t_min is not None and t_max > t_min else None,
        'by_class': {c: {
            'lines': lines[c], 'line_share': share(lines[c], total),
            'raw_bytes': raw_bytes[c], 'byte_share': share(raw_bytes[c], total_raw),
            'zstd_bytes': comp_bytes[c] if comp else None,
            'zstd_share': share(comp_bytes[c], total_comp) if comp else None,
            'zstd_ratio': round(raw_bytes[c] / comp_bytes[c], 2) if comp and comp_bytes[c] else None,
        } for c in CLASSES},
        'noise': {
            'lines': lines[PERIODIC] + lines[REPEAT],
            'line_share': share(lines[PERIODIC] + lines[REPEAT], total),
            'byte_share': share(raw_bytes[PERIODIC] + raw_bytes[REPEAT], total_raw),
            'zstd_share': share(comp_bytes[PERIODIC] + comp_bytes[REPEAT], total_comp) if comp else None,
        },
        'episodes': episodes,
        'by_logger': sorted(({'logger': lg, 'lines': c['lines'], 'line_share': share(c['lines'], total),
                              'file_bytes': c['file_bytes'], 'byte_share': share(c['file_bytes'], file_bytes),
                              'noise_share_in_logger': share(c['noise_lines'], c['lines'])}
                             for lg, c in by_logger.items()), key=lambda x: -x['lines']),
        'by_type': types,
        'candidates_not_in_rules': candidates,
        'by_hour': hours,
        'per_device_hour': {d: {h: dict(c) for h, c in hs.items()} for d, hs in per_dev_hour.items()},
    }
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, 'w', encoding='utf-8') as f:
        json.dump(result, f, ensure_ascii=False, indent=1)
    n = result['noise']
    print(f"{a.label}: {total:,} lines, noise {n['line_share']:.2%} lines / {n['byte_share']:.2%} bytes"
          + (f" / {n['zstd_share']:.2%} zstd" if comp else '') + f", {result['elapsed_s']}s")


if __name__ == '__main__':
    main()

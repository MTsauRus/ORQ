"""BUF-304 노이즈 규칙을 파일 기준 측정에 쓰는 해석기.

규칙의 정본은 backend/src/main/resources/noise-rules.json 하나다. 이 모듈은 그 파일을 읽어
원문 한 줄(JSONL)을 none · periodic · repeat로 나눈다. 백엔드 NoiseRules(조회 SQL 식)와 같은 뜻이어야 하며,
둘이 같은지는 verify.py가 end-to-end 결과로 대조한다(E2). 표준 라이브러리만 쓴다.
"""

import json

NONE, PERIODIC, REPEAT = 'none', 'periodic', 'repeat'


class Rules:
    def __init__(self, path):
        with open(path, encoding='utf-8') as f:
            spec = json.load(f)
        self.version = spec['version']
        self.rules = []
        for r in spec['rules']:
            events = {tuple(e.split('/', 1)) for e in r['events']}
            self.rules.append({
                'class': r['class'], 'level': r['level'], 'events': events,
                'data': dict(sorted(r.get('data', {}).items())), 'episode': r.get('episode'),
                'events_list': [tuple(e.split('/', 1)) for e in r['events']],
            })

    def classify(self, rec):
        """rec = json.loads(원문) 결과. 해석 실패 · 필수 키 누락은 호출 쪽에서 None으로 넘긴다(= INVALID → none).

        반환: (분류, 맞은 규칙 또는 None)
        """
        if rec is None:
            return NONE, None
        lvl, grp, ev, data = rec.get('lvl'), rec.get('grp'), rec.get('ev'), rec.get('data')
        for r in self.rules:
            if lvl != r['level'] or (grp, ev) not in r['events']:
                continue
            if r['data']:
                if not isinstance(data, dict):
                    continue
                # JSONExtractString(data_json, k) = v : 문자열 값만 같다고 본다
                if any(not isinstance(data.get(k), str) or data[k] != v for k, v in r['data'].items()):
                    continue
            return r['class'], r
        return NONE, None

    # ── 백엔드 NoiseRules.classExpression()과 같은 SQL(측정용 임시 테이블 E9에서만 쓴다) ──
    def class_expression(self):
        parts = ["multiIf(parse_status != 'VALID', 'none'"]
        for r in self.rules:
            cond = f"level = '{r['level']}' AND "
            ev = r['events_list']
            if len(ev) == 1:
                cond += f"event_group = '{ev[0][0]}' AND event_name = '{ev[0][1]}'"
            else:
                cond += '(event_group, event_name) IN (' + ', '.join(f"('{g}', '{n}')" for g, n in ev) + ')'
            for k, v in r['data'].items():
                cond += f" AND JSONExtractString(data_json, '{k}') = '{v}'"
            parts.append(f"{cond}, '{r['class']}'")
        parts.append("'none')")
        return ', '.join(parts)


def parse_line(raw_bytes):
    """백엔드 NormalizedLineParser처럼 최상위 5키가 있는 JSON 객체만 VALID로 본다(근사)."""
    try:
        rec = json.loads(raw_bytes)
    except ValueError:
        return None
    if not isinstance(rec, dict) or not all(k in rec for k in ('time', 'lvl', 'grp', 'ev', 'data')):
        return None
    return rec


def iso_ms(t):
    """'2026-01-05T00:00:00.193Z' → epoch ms(UTC)."""
    import datetime
    return int(datetime.datetime.fromisoformat(t.replace('Z', '+00:00')).timestamp() * 1000)


def split_episodes(times_by_key, max_gap_ms):
    """{구간 키: [ms...]} → [(줄 수, 첫 줄~마지막 줄 ms)]. 백엔드 NoiseReader의 arraySplit과 같은 규칙."""
    out = []
    for ts in times_by_key.values():
        ts.sort()
        start = prev = ts[0]
        n = 1
        for t in ts[1:]:
            if t - prev > max_gap_ms:
                out.append((n, prev - start))
                start, n = t, 0
            prev = t
            n += 1
        out.append((n, prev - start))
    return out

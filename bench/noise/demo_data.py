"""BUF-304 화면 캡처용 합성 로그. 장비 DEMO-0001, 2030-01-01 00:00~00:10(UTC)를 수집 API로 넣는다.

시뮬레이터 출력을 쓰지 않는다(스크린샷에 원문이 보이므로, 대외비 §0). 이벤트 종류 이름만 같고
mth · 값은 전부 지어낸 것이다. 주기 스냅샷 · 반복 대기 · 사건 줄의 대략적인 비율만 흉내 낸다.

  python demo_data.py --api http://backend:8080
"""

import argparse
import json
import random
import urllib.request

T0 = 1_893_456_000_000  # 2030-01-01T00:00:00Z
DEV = 'DEMO-0001'
RUN = 'buf304-demo'


def iso(ms):
    import datetime
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.UTC).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'


def lines(minutes):
    rnd = random.Random(304)
    end = T0 + minutes * 60_000
    out = []  # (ms, 파일, lvl, grp, ev, data)

    def every(step, f):
        t = T0 + rnd.randrange(step)
        while t < end:
            out.append((t, *f(t)))
            t += step

    every(100, lambda t: ('SIDEB', 'DEBUG', 'DEV', 'LOOP_STATS', {'mth': 'DemoStatus', 'spent_ms': rnd.randint(1, 9)}))
    every(140, lambda t: ('SEQ', 'DEBUG', 'MOT', 'RUN_SAMPLE', {'mth': 'DemoDrive', 'speed': rnd.randint(0, 900)}))
    every(150, lambda t: ('SEQ', 'DEBUG', 'POS', 'TAG_ADJUST', {'mth': 'DemoOps', 'result': 'reject'}))
    every(150, lambda t: ('SIDEA', 'DEBUG', 'POS', 'TAG_READ', {'mth': 'DemoOpsSet', 'target': 'moving'}))
    every(260, lambda t: ('SIDEA', 'DEBUG', 'COM', 'UNIT_REPORT', {'mth': 'DemoReport', 'seq': rnd.randint(1, 99)}))
    every(4000, lambda t: ('SEQ', 'INFO', 'SEQ', 'PHASE_SHIFT', {'mth': 'DemoFsm', 'from': 'GO', 'to': 'WAIT'}))
    every(2200, lambda t: ('SIDEA', 'INFO', 'MOT', 'MOVE_ORDER', {'mth': 'DemoGo', 'step': 'exec', 'node': rnd.randint(1, 60)}))
    # 통과 대기: 20초마다 3초쯤 같은 노드에서 96ms 간격 WARN, 끝나면 INFO approved
    w = T0 + 7_000
    while w < end:
        node = rnd.randint(1, 60)
        n = rnd.randint(20, 45)
        for i in range(n):
            out.append((w + i * 96, 'SIDEA', 'WARN', 'MOT', 'GATE_CHECK',
                        {'mth': 'DemoPass', 'node': node, 'gate': 'blocked', 'by': 'speed'}))
        out.append((w + n * 96, 'SIDEA', 'INFO', 'MOT', 'GATE_CHECK',
                    {'mth': 'DemoPass', 'node': node, 'gate': 'approved', 'by': 'ocs'}))
        w += 20_000
    out.append((T0 + 185_000, 'SIDEA', 'ERROR', 'ALM', 'ALARM',
                {'mth': 'DemoAlarm', 'state': 'set', 'code': 9999, 'name': 'DEMO_ALARM'}))
    out.append((T0 + 215_000, 'SIDEA', 'INFO', 'ALM', 'ALARM', {'mth': 'DemoAlarm', 'state': 'clear', 'code': 9999}))
    out.sort()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--api', required=True)
    ap.add_argument('--minutes', type=int, default=10)
    a = ap.parse_args()
    offsets = {}
    batch = []
    sent = 0
    for t, fam, lvl, grp, ev, data in lines(a.minutes):
        raw = json.dumps({'time': iso(t), 'lvl': lvl, 'grp': grp, 'ev': ev, 'data': data}, separators=(',', ':'))
        src = (f'/logs/{RUN}/{DEV}/MainLogger/MAIN_A/20300101_09_MAIN_A.jsonl' if fam == 'SEQ'
               else f'/logs/{RUN}/{DEV}/SideLogger/{fam}_20300101_09.jsonl')
        off = offsets.get(src, 0)
        offsets[src] = off + len(raw.encode()) + 1
        batch.append(json.dumps({'device_id': DEV, 'source': src, 'offset': off,
                                 'collected_at': iso(t + 300), 'raw': raw}))
        if len(batch) == 2000:
            sent += post(a.api, batch)
            batch = []
    if batch:
        sent += post(a.api, batch)
    print(f'sent {sent} synthetic lines for {DEV}')


def post(api, batch):
    req = urllib.request.Request(api + '/api/v1/logs', ('\n'.join(batch) + '\n').encode(),
                                 {'Content-Type': 'application/x-ndjson'})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())['accepted']


if __name__ == '__main__':
    main()

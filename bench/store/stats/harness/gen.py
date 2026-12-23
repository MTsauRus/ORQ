"""B-1 집계 SQL 검증용 가짜 데이터와 사례(기대값) 생성. data/ 원문을 쓰지 않는다. 장비 ID는 OHT-EX-*.

출력: insert.sql(INSERT 묶음 = part 하나씩), cases.json(요청 + 손으로 정한 기대값), random_cases.json(무작위 조건, 기대값 없음 → 목록·집계 상호 비교)
"""
import json, random, sys
from datetime import datetime, timedelta, timezone

OUT = sys.argv[1]
T0 = datetime(2030, 1, 1, tzinfo=timezone.utc)


def ts(sec, us=False):
    t = T0 + timedelta(seconds=sec)
    return t.strftime('%Y-%m-%d %H:%M:%S.') + (f'{t.microsecond:06d}' if us else f'{t.microsecond // 1000:03d}')


def iso(sec):
    t = T0 + timedelta(seconds=sec)
    return t.strftime('%Y-%m-%dT%H:%M:%S.') + f'{t.microsecond // 1000:03d}Z'


def src(dev, logger='MAIN_A'):
    return f'{dev}/MainLogger/{logger}/20300101_00_{logger}.jsonl'


def row(dev, off, sec, level='INFO', grp='SEQ', ev='STEP', data=None, parse='VALID', ets='raw', collected=None, source=None):
    data = data if data is not None else {'mth': 'Step'}
    d = json.dumps(data, separators=(',', ':'))
    return {
        'schema_version': 1, 'device_id': dev, 'source': source or src(dev), 'offset': off,
        'log_family': 'MainLogger', 'log_type': 'MAIN_A',
        'collected_at': ts(collected if collected is not None else sec + 1, True), 'received_at': ts(sec + 2),
        'event_time': ts(sec), 'event_time_source': ets, 'level': level, 'event_group': grp, 'event_name': ev,
        'parse_status': parse, 'parse_error': '' if parse == 'VALID' else 'fake parse error',
        'raw_input': json.dumps({'time': iso(sec), 'lvl': level, 'grp': grp, 'ev': ev, 'data': data}, separators=(',', ':')),
        'data_input': d, 'shape': '',
    }


def frow(dev, off, sec, reason, level='', grp='', ev='', data=None, parse='INVALID', ets='received_at'):
    d = json.dumps(data if data is not None else {}, separators=(',', ':'))
    return {
        'schema_version': 1, 'device_id': dev, 'source': src(dev), 'offset': off,
        'log_family': 'MainLogger', 'log_type': 'MAIN_A',
        'collected_at': ts(sec + 1, True), 'received_at': ts(sec + 2), 'event_time': ts(sec), 'event_time_source': ets,
        'level': level, 'event_group': grp, 'event_name': ev, 'data_json': d, 'parse_status': parse,
        'parse_error': 'fake', 'raw': 'fake raw line', 'failure_reason': reason,
    }


batches = []  # (table, [rows]) — 묶음 하나 = INSERT 하나 = part 하나
def put(rows, table='logs_v2'):
    batches.append((table, rows if isinstance(rows, list) else [rows]))

H = 3600
cases = []
def case(name, req, expect, track='stored', bucket_s=60, note=''):
    cases.append({'name': name, 'track': track, 'bucket_s': bucket_s, 'request': req, 'expect': expect, 'note': note})

W1 = {'from': iso(0), 'to': iso(H)}  # 기본 창 [00:00, 01:00)

# C1 같은 identity 같은 내용 3번(서로 다른 part)
d = 'OHT-EX-C01'
for _ in range(3): put(row(d, 100, 10))
case('C1 같은 내용 3번 INSERT', {**W1, 'device_ids': [d]}, {'total': 1, 'errors': 0})

# C2 재전송: collected_at만 다름
d = 'OHT-EX-C02'
put(row(d, 100, 10, collected=11)); put(row(d, 100, 10, collected=99))
case('C2 재전송(collected_at만 다름)', {**W1, 'device_ids': [d]}, {'total': 1, 'errors': 0})

# C3 ERROR → INFO
d = 'OHT-EX-C03'
put(row(d, 100, 10, level='ERROR')); put(row(d, 100, 10, level='INFO'))
case('C3 재해석 ERROR→INFO', {**W1, 'device_ids': [d]}, {'total': 1, 'errors': 0})
case('C3b ERROR→INFO · only_errors', {**W1, 'device_ids': [d], 'only_errors': True}, {'total': 0, 'errors': 0})
case('C3c ERROR→INFO · levels[ERROR]', {**W1, 'device_ids': [d], 'levels': ['ERROR']}, {'total': 0, 'errors': 0})

# C4 INFO → ERROR
d = 'OHT-EX-C04'
put(row(d, 100, 10, level='INFO')); put(row(d, 100, 10, level='ERROR'))
case('C4 재해석 INFO→ERROR', {**W1, 'device_ids': [d]}, {'total': 1, 'errors': 1, 'last_error_at': iso(10)})

# C5 재해석으로 event_time이 칸 경계를 넘음(1분 칸)
d = 'OHT-EX-C05'
put(row(d, 100, 59)); put(row(d, 100, 60))
case('C5 재해석 시각이 칸을 넘음', {**W1, 'device_ids': [d]}, {'total': 1, 'errors': 0, 'buckets': {iso(0): 0, iso(60): 1}})

# C6 새 버전이 기간 밖 / 반대
d = 'OHT-EX-C06'
put(row(d, 100, 5 * 60)); put(row(d, 100, 15 * 60))        # 옛 00:05(안) → 새 00:15(밖)
put(row(d, 200, 15 * 60)); put(row(d, 200, 5 * 60))        # 옛 00:15(밖) → 새 00:05(안)
case('C6 새 버전이 기간 밖/안으로 이동', {'from': iso(0), 'to': iso(600), 'device_ids': [d]}, {'total': 1, 'errors': 0},
     note='offset 100은 빠지고 200만 남아야 함')

# C7 조건이 옛 버전에만 / 새 버전에만 맞음
d = 'OHT-EX-C07'
put(row(d, 100, 10, level='ERROR', data={'mth': 'Step', 'msg': 'OLDTOKEN'}))
put(row(d, 100, 10, level='INFO', data={'mth': 'Step', 'msg': 'NEWTOKEN'}))
case('C7a 옛 버전에만 맞는 text', {**W1, 'device_ids': [d], 'text': 'OLDTOKEN'}, {'total': 0, 'errors': 0})
case('C7b 새 버전에만 맞는 text', {**W1, 'device_ids': [d], 'text': 'NEWTOKEN'}, {'total': 1, 'errors': 0})
case('C7c 옛 버전에만 맞는 only_errors', {**W1, 'device_ids': [d], 'only_errors': True}, {'total': 0, 'errors': 0})
case('C7d 새 버전에만 맞는 levels[INFO]', {**W1, 'device_ids': [d], 'levels': ['INFO']}, {'total': 1, 'errors': 0})

# C8 경계(5분 칸): from 포함 · to 제외 · 칸 경계는 뒤 칸 · to-1ms 포함
d = 'OHT-EX-C08'
put([row(d, 1, 0), row(d, 2, 300), row(d, 3, H - 0.001), row(d, 4, H)])
case('C8 경계(5분 칸)', {**W1, 'device_ids': [d]}, {'total': 3, 'errors': 0,
     'buckets': {iso(0): 1, iso(300): 1, iso(H - 300): 1, iso(600): 0}}, bucket_s=300)

# C9 부분 칸: [00:02:30, 00:17:30) 5분 칸
d = 'OHT-EX-C09'
put([row(d, 1, 150), row(d, 2, 299.999), row(d, 3, 720), row(d, 4, 1049.999), row(d, 5, 1050), row(d, 6, 149.999)])
case('C9 부분 칸', {'from': iso(150), 'to': iso(1050), 'device_ids': [d]}, {'total': 4, 'errors': 0,
     'buckets': {iso(0): 2, iso(300): 0, iso(600): 1, iso(900): 1}}, bucket_s=300,
     note='계약상 첫 칸 [00:02:30,00:05) · 끝 칸 [00:15,00:17:30)로 잘림')

# C10 빈 device_id(별도 날 2030-01-02, 장비 조건 없이 조회)
DAY2 = 24 * H
put([row('', 1, DAY2 + 10, source='nodev/MainLogger/MAIN_A/x.jsonl'), row('OHT-EX-C10', 1, DAY2 + 20, level='ERROR')])
case('C10 빈 device_id', {'from': iso(DAY2), 'to': iso(DAY2 + H)}, {'total': 2, 'errors': 1,
     'devices': {'': [1, 0], 'OHT-EX-C10': [1, 1]}})

# C11 오류 판정
d = 'OHT-EX-C11'
put([row(d, 1, 10, level='ERROR'), row(d, 2, 11, level='FATAL'), row(d, 3, 12, level='INFO', data={'mth': 'm', 'result': 'fail'}),
     row(d, 4, 13, level='WARN', data={'mth': 'm', 'result': 'fail'}), row(d, 5, 14, level='INFO', data={'mth': 'm', 'result': 'ok'}),
     row(d, 6, 15, level='DEBUG')])
case('C11a 오류 판정 전체', {**W1, 'device_ids': [d]}, {'total': 6, 'errors': 4, 'last_error_at': iso(13)})
case('C11b only_errors', {**W1, 'device_ids': [d], 'only_errors': True}, {'total': 4, 'errors': 4})
case('C11c levels[ERROR,FATAL](errorLevelsOnly 경로)', {**W1, 'device_ids': [d], 'levels': ['ERROR', 'FATAL']}, {'total': 2, 'errors': 2})

# C12 text
d = 'OHT-EX-C12'
put([row(d, 1, 10, data={'mth': 'm', 'msg': 'AB_C%D'}), row(d, 2, 11, data={'mth': 'm', 'msg': 'x\\y'}),
     row(d, 3, 12, data={'mth': 'm', 'msg': 'Hello'}), row(d, 4, 13, data={'mth': 'm', 'msg': 'hello'}),
     row(d, 5, 14, data={'mth': 'm', 'msg': 'Q'}), row(d, 6, 15, data={'mth': 'm', 'n': 7})])
case('C12a text escape _ %', {**W1, 'device_ids': [d], 'text': '_C%'}, {'total': 1, 'errors': 0})
case('C12b text 역슬래시', {**W1, 'device_ids': [d], 'text': '\\'}, {'total': 1, 'errors': 0})
case('C12c text 대소문자', {**W1, 'device_ids': [d], 'text': 'Hello'}, {'total': 1, 'errors': 0})
case('C12d text 1글자', {**W1, 'device_ids': [d], 'text': 'Q'}, {'total': 1, 'errors': 0})
case('C12e text 2글자', {**W1, 'device_ids': [d], 'text': 'll'}, {'total': 2, 'errors': 0})
case('C12f text 숫자는 대상 아님', {**W1, 'device_ids': [d], 'text': '7'}, {'total': 0, 'errors': 0})

# C13 message(err · reason)
d = 'OHT-EX-C13'
put([row(d, 1, 10, data={'mth': 'm', 'err': 'SAMPLE_CLAW_TIMEOUT'}), row(d, 2, 11, data={'mth': 'm', 'reason': 'GRIP_SLOW'}), row(d, 3, 12)])
case('C13a message 두 열', {**W1, 'device_ids': [d], 'message': 'GRIP'}, {'total': 2, 'errors': 0})
case('C13b message err만', {**W1, 'device_ids': [d], 'message': 'TIMEOUT'}, {'total': 1, 'errors': 0})

# C14 data 조건
d = 'OHT-EX-C14'
put([row(d, 1, 10, data={'mth': 'm', 'phase': 'start', 'speed': 5}), row(d, 2, 11, data={'mth': 'm', 'phase': 'end', 'speed': 12.5}),
     row(d, 3, 12, data={'mth': 'm', 'speed': 'fast'}), row(d, 4, 13, data={'mth': 'm'}),
     row(d, 5, 14, data={'mth': 'm', 'alignment': True}), row(d, 6, 15, data={'mth': 'm', 'alignment': False})])
case('C14a data 문자열 =', {**W1, 'device_ids': [d], 'data': [{'path': 'phase', 'op': '=', 'value': 'start'}]}, {'total': 1, 'errors': 0})
case('C14b data 숫자 >=', {**W1, 'device_ids': [d], 'data': [{'path': 'speed', 'op': '>=', 'value': 10}]}, {'total': 1, 'errors': 0})
case('C14c data 숫자 != (경로 없음·타입 다름 제외)', {**W1, 'device_ids': [d], 'data': [{'path': 'speed', 'op': '!=', 'value': 5}]}, {'total': 1, 'errors': 0})
case('C14d data 불리언', {**W1, 'device_ids': [d], 'data': [{'path': 'alignment', 'op': '=', 'value': True}]}, {'total': 1, 'errors': 0})

# C15 noise + 재해석으로 분류가 바뀜
d = 'OHT-EX-C15'
put([row(d, 1, 10, level='DEBUG', grp='DEV', ev='LOOP_STATS'),
     row(d, 2, 11, level='WARN', grp='MOT', ev='GATE_CHECK', data={'mth': 'm', 'gate': 'blocked'}),
     row(d, 3, 12, level='WARN', grp='MOT', ev='GATE_CHECK', data={'mth': 'm', 'gate': 'approved'}),
     row(d, 4, 13), row(d, 5, 14, level='DEBUG', grp='DEV', ev='LOOP_STATS', parse='INVALID'),
     row(d, 6, 15, level='DEBUG', grp='DEV', ev='LOOP_STATS')])
put(row(d, 6, 15, level='INFO', grp='DEV', ev='LOOP_STATS'))  # 6번: periodic → none으로 재해석
case('C15a noise include', {**W1, 'device_ids': [d], 'noise': 'include'}, {'total': 6, 'errors': 0})
case('C15b noise exclude', {**W1, 'device_ids': [d], 'noise': 'exclude'}, {'total': 4, 'errors': 0})
case('C15c noise only', {**W1, 'device_ids': [d], 'noise': 'only'}, {'total': 2, 'errors': 0})

# C16 적재 실패 트랙
d = 'OHT-EX-C16'
put([frow(d, 1, 10, 'INVALID_TIME', ets='received_at'), frow(d, 2, 70, 'INVALID_FIELD', ets='raw'),
     frow(d, 3, 80, 'INVALID_FIELD', ets='raw'), frow(d, 4, 90, 'INVALID_SHAPE_SYNTAX', ets='raw'),
     frow(d, 5, 100, 'INVALID_FIELD', level='DEBUG', grp='DEV', ev='LOOP_STATS', parse='VALID', ets='raw')], table='log_failures')
put(frow(d, 3, 80, 'INVALID_FIELD', ets='raw'), table='log_failures')    # 3번 중복
put(row(d, 4, 90))                                                          # 4번 identity가 정상 표에도 있음
case('C16a 실패 트랙 합계·사유', {**W1, 'device_ids': [d], 'noise': 'include'}, {'total': 5,
     'reasons': {'INVALID_TIME': 1, 'INVALID_FIELD': 3, 'INVALID_SHAPE_SYNTAX': 1}, 'buckets': {iso(0): 1, iso(60): 4}}, track='failed')
case('C16b 실패 트랙 noise exclude', {**W1, 'device_ids': [d], 'noise': 'exclude'}, {'total': 4}, track='failed')
case('C16c 같은 identity 정상 트랙', {**W1, 'device_ids': [d]}, {'total': 1, 'errors': 0})

# C17 장비 100대 지정, 3대만 로그 있음
devs = [f'OHT-EX-C17-{i:03d}' for i in range(100)]
put([row(devs[3], 1, 10, level='ERROR'), row(devs[3], 2, 11), row(devs[50], 1, 12), row(devs[99], 1, 13, level='FATAL')])
case('C17 장비 100대', {**W1, 'device_ids': devs}, {'total': 4, 'errors': 2,
     'devices': {devs[3]: [2, 1], devs[50]: [1, 0], devs[99]: [1, 1]}})

# C18 빈 결과
case('C18 빈 결과', {**W1, 'device_ids': ['OHT-EX-NONE']}, {'total': 0, 'errors': 0, 'devices': {}})

# 시간 칸 1·5·15·60분: 2030-01-03 하루에 장비 2대 × 분당 몇 줄
DAY3 = 2 * 24 * H
rng = random.Random(20301103)
bulk = []
for dev in ('OHT-EX-B1', 'OHT-EX-B2'):
    for i in range(1500):
        s = DAY3 + rng.uniform(0, 6 * H)
        bulk.append(row(dev, i, round(s, 3), level=rng.choice(['INFO', 'INFO', 'DEBUG', 'WARN', 'ERROR'])))
for k in range(0, len(bulk), 400): put(bulk[k:k + 400])
for b in (60, 300, 900, 3600):
    case(f'BKT {b // 60}분 칸(6시간, 부분 시작)', {'from': iso(DAY3 + 450), 'to': iso(DAY3 + 6 * H - 450),
         'device_ids': ['OHT-EX-B1', 'OHT-EX-B2']}, {'bucket_sum': True}, bucket_s=b)

# 무작위: 장비 5대 × identity 300 × 버전 1~3, 시각 2030-01-04 2시간
DAY4 = 3 * 24 * H
rng = random.Random(4)
rnd_batches = [[] for _ in range(8)]
words = ['ALPHA', 'BRAVO', 'CHARLIE', 'DELTA', 'ECHO']
for dev_i in range(5):
    dev = f'OHT-EX-R{dev_i}'
    for off in range(300):
        for v in range(rng.randint(1, 3)):
            lvl = rng.choice(['DEBUG', 'INFO', 'INFO', 'WARN', 'ERROR', 'FATAL'])
            grp, ev = rng.choice([('SEQ', 'STEP'), ('DEV', 'LOOP_STATS'), ('MOT', 'GATE_CHECK'), ('ALM', 'ALARM'), ('TRF', 'LOAD')])
            data = {'mth': rng.choice(['Load', 'Move']), 'msg': rng.choice(words)}
            if rng.random() < 0.2: data['result'] = 'fail'
            if grp == 'MOT': data['gate'] = rng.choice(['blocked', 'approved'])
            if grp == 'ALM': data['code'] = rng.choice([1001, 1002])
            sec = DAY4 + rng.uniform(0, 2 * H)
            rnd_batches[min(v * 3 + rng.randint(0, 2), 7)].append(row(dev, off, round(sec, 3), lvl, grp, ev, data))
for b in rnd_batches:
    if b: put(b)
rcases = []
for i in range(120):
    req = {'from': iso(DAY4 + rng.choice([0, 600, 1800])), 'to': iso(DAY4 + rng.choice([3600, 5400, 7200]))}
    if rng.random() < 0.5: req['device_ids'] = rng.sample([f'OHT-EX-R{k}' for k in range(5)], rng.randint(1, 3))
    if rng.random() < 0.3: req['levels'] = rng.sample(['DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL'], rng.randint(1, 2))
    if rng.random() < 0.3: req['groups'] = rng.sample(['SEQ', 'DEV', 'MOT', 'ALM', 'TRF'], rng.randint(1, 2))
    if rng.random() < 0.25: req['only_errors'] = True
    if rng.random() < 0.3: req['text'] = rng.choice(words + ['HA', 'O'])
    if rng.random() < 0.15: req['alarm_code'] = rng.choice([1001, 1002])
    if rng.random() < 0.15: req['method'] = rng.choice(['Load', 'Move'])
    req['noise'] = rng.choice(['include', 'exclude', 'only'])
    rcases.append({'name': f'R{i:03d}', 'track': 'stored', 'bucket_s': rng.choice([60, 300, 900]), 'request': req, 'expect': {}})

# 재전송 무작위(v0.3, FINAL 없는 집계 검증): 장비 5대 × identity 300(+ 실패 60) × 같은 내용 사본 1~3(서로 다른 part),
# 시각 2030-01-05 2시간. 지금 시스템의 물리 중복(재전송 · 재소비)은 같은 줄을 같은 해석기로 다시 넣은 것이라 내용이 같다.
# 위 R 장비(사본마다 내용이 다름 = 재해석)와 날짜를 나눠, 장비를 지정하지 않은 조건도 이 데이터만 본다.
DAY5 = 4 * 24 * H
rng2 = random.Random(5)
dup_batches = [[] for _ in range(6)]
dup_failures = [[] for _ in range(3)]
for dev_i in range(5):
    dev = f'OHT-EX-S{dev_i}'
    for off in range(300):
        lvl = rng2.choice(['DEBUG', 'INFO', 'INFO', 'WARN', 'ERROR', 'FATAL'])
        grp, ev = rng2.choice([('SEQ', 'STEP'), ('DEV', 'LOOP_STATS'), ('MOT', 'GATE_CHECK'), ('ALM', 'ALARM'), ('TRF', 'LOAD')])
        data = {'mth': rng2.choice(['Load', 'Move']), 'msg': rng2.choice(words)}
        if rng2.random() < 0.2: data['result'] = 'fail'
        if grp == 'MOT': data['gate'] = rng2.choice(['blocked', 'approved'])
        if grp == 'ALM': data['code'] = rng2.choice([1001, 1002])
        sec = round(DAY5 + rng2.uniform(0, 2 * H), 3)
        for b in rng2.sample(range(6), rng2.randint(1, 3)):
            # 재소비 사본은 collected_at까지 같고, 클라이언트 재전송 사본은 collected_at만 다를 수 있다
            dup_batches[b].append(row(dev, off, sec, lvl, grp, ev, data, collected=sec + 1 + (b % 2)))
    for off in range(1000, 1060):
        reason = rng2.choice(['INVALID_TIME', 'INVALID_FIELD', 'INVALID_SHAPE_SYNTAX'])
        lvl, grp, ev = rng2.choice([('', '', ''), ('DEBUG', 'DEV', 'LOOP_STATS'), ('ERROR', 'SEQ', 'STEP')])
        sec = round(DAY5 + rng2.uniform(0, 2 * H), 3)
        for b in rng2.sample(range(3), rng2.randint(1, 2)):
            dup_failures[b].append(frow(dev, off, sec, reason, lvl, grp, ev, parse='INVALID' if not lvl else 'VALID'))
for b in dup_batches:
    if b: put(b)
for b in dup_failures:
    if b: put(b, table='log_failures')
dcases = []
for i in range(120):
    req = {'from': iso(DAY5 + rng2.choice([0, 600, 1800])), 'to': iso(DAY5 + rng2.choice([3600, 5400, 7200]))}
    if rng2.random() < 0.5: req['device_ids'] = rng2.sample([f'OHT-EX-S{k}' for k in range(5)], rng2.randint(1, 3))
    failed = i % 6 == 5
    if not failed:
        if rng2.random() < 0.3: req['levels'] = rng2.sample(['DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL'], rng2.randint(1, 2))
        if rng2.random() < 0.3: req['groups'] = rng2.sample(['SEQ', 'DEV', 'MOT', 'ALM', 'TRF'], rng2.randint(1, 2))
        if rng2.random() < 0.25: req['only_errors'] = True
        if rng2.random() < 0.3: req['text'] = rng2.choice(words + ['HA', 'O'])
        if rng2.random() < 0.15: req['alarm_code'] = rng2.choice([1001, 1002])
        if rng2.random() < 0.15: req['method'] = rng2.choice(['Load', 'Move'])
    req['noise'] = rng2.choice(['include', 'exclude', 'only'])
    dcases.append({'name': f'D{i:03d}', 'track': 'failed' if failed else 'stored',
                   'bucket_s': rng2.choice([60, 300, 900]), 'request': req, 'expect': None})

with open(f'{OUT}/insert.sql', 'w') as f:
    cols_v2 = list(row('x', 0, 0).keys()); cols_f = list(frow('x', 0, 0, 'R').keys())
    for table, rows_ in batches:
        cols = cols_v2 if table == 'logs_v2' else cols_f
        f.write(f"INSERT INTO oht.{table} ({', '.join('`'+c+'`' for c in cols)}) SETTINGS insert_deduplicate=0 FORMAT JSONEachRow\n")
        for r in rows_: f.write(json.dumps(r, ensure_ascii=False) + '\n')
        f.write(';\n')
json.dump(cases, open(f'{OUT}/cases.json', 'w'), ensure_ascii=False, indent=1)
json.dump(rcases, open(f'{OUT}/random_cases.json', 'w'), ensure_ascii=False, indent=1)

json.dump(dcases, open(f'{OUT}/resend_cases.json', 'w'), ensure_ascii=False, indent=1)
print('batches', len(batches), 'rows', sum(len(r) for _, r in batches), 'cases', len(cases), 'random', len(rcases), 'resend', len(dcases))

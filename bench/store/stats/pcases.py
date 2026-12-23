"""P1~P13 사례 정의(v0.2 §5-2 · v0.3 §5). 템플릿 생성용 요청(자리표시 값)을 templates-in.json으로 쓴다.

자리표시 값은 SQL 모양만 정한다. 실제 값(기간 · 장비 · 문구 · data 값)은 실행할 때 파라미터로 바꿔 끼운다.
SQL 모양을 바꾸는 요소(장비 수 100 · 레벨/그룹 개수 · text 유무 · data 경로)는 여기서 고정한다.
"""
import json, sys

PLACE_FROM, PLACE_TO = '2030-01-01T00:00:00Z', '2030-01-01T01:00:00Z'
DEV100 = [f'OHT-PLACEHOLDER-{i:03d}' for i in range(100)]
DATA_PATHS = ['held_ms', 'speed']          # P10 후보. 측정 DB에 있는 경로를 --data-path로 고른다

# id, 계열(좁은→넓은 순서), 범위(초), 트랙, 집계 방식, 요청(자리표시), 설명
H = 3600
CASES = [
    ('P4',   'dev100',   1 * H,  'stored', 'A', {'device_ids': DEV100}, '최근 1시간 · 장비 100대'),
    ('P1',   'all',      1 * H,  'stored', 'A', {}, '최근 1시간 · 전체 장비'),
    ('P6a',  'errors',   1 * H,  'stored', 'A', {'only_errors': True}, '최근 1시간 · 전체 · only_errors'),
    ('P6b',  'errlv',    1 * H,  'stored', 'A', {'levels': ['ERROR', 'FATAL']}, '최근 1시간 · 전체 · levels[ERROR,FATAL](errorLevelsOnly 경로)'),
    ('P7a',  'lvgrp',    1 * H,  'stored', 'A', {'levels': ['WARN', 'ERROR'], 'groups': ['ALM', 'TRF']}, '최근 1시간 · 전체 · levels[WARN,ERROR] + groups[ALM,TRF]'),
    ('P9a',  'rare',     1 * H,  'stored', 'A', {'text': 'PLACEHOLDER'}, '최근 1시간 · 전체 · 드문 text'),
    ('P8a',  'common',   1 * H,  'stored', 'A', {'text': 'PLACEHOLDER'}, '최근 1시간 · 전체 · 흔한 text'),
    ('P10a', 'data',     1 * H,  'stored', 'A', {'data': 'PATH'}, '최근 1시간 · 전체 · data 숫자 >='),
    ('P11a', 'noise',    1 * H,  'stored', 'A', {'noise': 'exclude'}, '최근 1시간 · 전체 · 반복·주기 제외'),
    ('P12a', 'failed',   1 * H,  'failed', 'A', {}, '최근 1시간 · 전체 · 적재 실패 트랙'),
    ('P13a', 'splitP1',  1 * H,  'stored', 'B', {}, 'P1 조건 · 분리 집계(B)'),
    ('P13c', 'splitP8',  1 * H,  'stored', 'B', {'text': 'PLACEHOLDER'}, 'P8a 조건 · 분리 집계(B)'),
    ('P5',   'dev100',   24 * H, 'stored', 'A', {'device_ids': DEV100}, '최근 24시간 · 장비 100대'),
    ('P6c',  'errors',   24 * H, 'stored', 'A', {'only_errors': True}, '최근 24시간 · 전체 · only_errors'),
    ('P7b',  'lvgrp',    24 * H, 'stored', 'A', {'levels': ['WARN', 'ERROR'], 'groups': ['ALM', 'TRF']}, '최근 24시간 · 전체 · levels + groups'),
    ('P9b',  'rare',     24 * H, 'stored', 'A', {'text': 'PLACEHOLDER'}, '최근 24시간 · 전체 · 드문 text'),
    ('P8b',  'common',   24 * H, 'stored', 'A', {'text': 'PLACEHOLDER'}, '최근 24시간 · 전체 · 흔한 text'),
    ('P10b', 'data',     24 * H, 'stored', 'A', {'data': 'PATH'}, '최근 24시간 · 전체 · data 숫자 >='),
    ('P11b', 'noise',    24 * H, 'stored', 'A', {'noise': 'exclude'}, '최근 24시간 · 전체 · 반복·주기 제외'),
    ('P2',   'all',      24 * H, 'stored', 'A', {}, '최근 24시간 · 전체 장비'),
    ('P12b', 'failed',   24 * H, 'failed', 'A', {}, '최근 24시간 · 전체 · 적재 실패 트랙'),
    ('P13b', 'splitP1',  24 * H, 'stored', 'B', {}, 'P2 조건 · 분리 집계(B)'),
    ('P3',   'all',      7 * 24 * H, 'stored', 'A', {}, '최근 7일 · 전체 장비'),
]


def auto_bucket(seconds):
    """v0.3 §3-2 auto 규칙."""
    for limit, b in ((H, 60), (6 * H, 300), (24 * H, 900), (7 * 24 * H, 3600)):
        if seconds <= limit: return b
    raise ValueError('범위가 7일을 넘음')


def template_requests():
    out = []
    for cid, fam, rng, track, form, extra, desc in CASES:
        req = {'from': PLACE_FROM, 'to': PLACE_TO, 'noise': 'include', **{k: v for k, v in extra.items() if k != 'data'}}
        variants = [None]
        if extra.get('data') == 'PATH': variants = DATA_PATHS
        for path in variants:
            r = dict(req)
            if path: r['data'] = [{'path': path, 'op': '>=', 'value': 1}]
            key = cid if path is None else f'{cid}:{path}'
            out.append({'key': key, 'id': cid, 'family': fam, 'range_s': rng, 'bucket_s': auto_bucket(rng), 'track': track,
                        'form': form, 'desc': desc, 'data_path': path, 'request': r})
    return out


if __name__ == '__main__':
    json.dump(template_requests(), open(sys.argv[1], 'w'), ensure_ascii=False, indent=1)
    print(len(template_requests()), 'template requests')

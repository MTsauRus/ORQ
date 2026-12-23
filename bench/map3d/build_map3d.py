"""DSH-531 3D 견학 모드용 맵(map3d.json) 만들기. 입력은 백엔드가 맵 엑셀에서 만든 RailMap JSON(GET /api/v1/map 결과)이라
노드 · 링크 · 장비 · 포트 id 가 실시간 위치(linkId · nodeId)와 그대로 맞는다. 원본 맵에는 높이(Z)와 곡선 모양이 없어서 아래 규칙으로
**임의로** 붙인다(사용자 결정 2026-11-12 "Z 는 임의로"). 규칙은 결과 파일 assumptions 에 같이 적는다.

  python bench/map3d/build_map3d.py data/ohtsim/map/railmap.json data/ohtsim/map/map3d.json [--stations stations.json] [--transfer-speed 2]

--transfer-speed: 시연 생성기 --transfer-speed 와 같은 값. 견학 화면 이재 그림 속도를 맞춘다(결과 demo.transferSpeed).
--stations: 시연 생성기 정거장 목록(JSON {"stations": [{"name", "port", "node"}]})을 주면 결과에 stations(이름 · 차가 서는 노드 · 좌표)를
넣는다. 견학 화면이 그 노드 아래 바닥 칸 · 받침대를 그리고 이재(FOUP 집기 · 놓기)를 거기서 보여 준다. 없으면 stations 를 넣지 않는다.

입력 · 출력은 data/ 아래에만 둔다(맵 내용 — 레포에 넣지 않는다). 이 스크립트는 맵 내용을 담지 않는다.

규칙(mm):
- 레일 높이: 베이 간(interbay) 링크 4,000 · 베이 안(intrabay) 링크 3,600. 노드 높이는 닿은 링크가 모두 베이 간이면 4,000,
  아니면 3,600 — 베이 경계 노드는 3,600 이라 그 노드에 닿은 베이 간 링크는 경사로 이어진다.
- 곡선 링크(curve): 앞 · 뒤 링크의 현 방향을 접선(크기 = 현 길이)으로 한 3차 에르미트 곡선 9점. 앞뒤도 곡선이면 그 현 방향을 써서
  연달아 이어진 곡선도 매끈하다. 앞뒤 링크가 없으면 직선. 실제 궤적이 아니라 보기 좋게 만든 근사다(원본은 곡선 여부만 있음).
- 장비 높이: TOOL_GROUP 이름의 해시로 1,800~2,600(100 단위) — 같은 그룹은 같은 높이, 실행마다 같음. 바닥(z 0)에 세운다.
- 포트(OHT 가 FOUP 를 집고 놓는 곳)는 맵 Port 시트에 이미 있다(종류 · 링크 · 링크 출발에서 거리). 높이 · 옆 자리만 종류별로 붙인다:
  EQPPort(장비 로드포트) 바닥에서 900 · UTB(레일 바로 아래 선반) 레일 높이 - 1,300 · LSTB/RSTB(레일 옆 선반) 레일 높이 - 1,300 에
  진행 방향 왼쪽/오른쪽으로 900 비켜 둠(OHT 가 슬라이드로 옆으로 밀어 놓는 자리). 그 밖의 종류는 900.
  포트 x · y 는 변환기 값(링크 위 거리로 찍은 레일 위 점) 그대로, 옆 선반만 비켜 둔다.
"""
import hashlib
import json
import math
import sys
from datetime import datetime, timezone

INTER_Z = 4000.0
INTRA_Z = 3600.0
PORT_Z = 900.0
# 레일 아래 · 옆 선반(STB) 윗면: 레일 높이에서 이만큼 아래(mm) · 옆 선반은 레일에서 이만큼 옆(mm)
BUFFER_BELOW_RAIL = 1300.0
SIDE_BUFFER_OFFSET = 900.0
EQ_MIN, EQ_MAX, EQ_STEP = 1800, 2600, 100
CURVE_POINTS = 9
# 100° 넘게 도는 곡선은 점을 더(한 구간 회전을 작게)
CURVE_POINTS_TIGHT = 17


def eq_height(group: str) -> int:
    h = int(hashlib.sha1((group or '').encode('utf-8')).hexdigest()[:8], 16)
    steps = (EQ_MAX - EQ_MIN) // EQ_STEP + 1
    return EQ_MIN + (h % steps) * EQ_STEP


def unit(dx, dy):
    n = math.hypot(dx, dy)
    return (dx / n, dy / n) if n > 0 else None


def intersect(p, d, q, e):
    """p + t·d 와 q + s·e 의 교점(평행이면 None)"""
    den = d[0] * e[1] - d[1] * e[0]
    if abs(den) < 1e-9:
        return None
    t = ((q[0] - p[0]) * e[1] - (q[1] - p[1]) * e[0]) / den
    return (p[0] + t * d[0], p[1] + t * d[1]), t


def main(src, dst, stations_path=None, transfer_speed=None):
    m = json.load(open(src, encoding='utf-8'))
    nodes = {n['id']: n for n in m['nodes']}
    bays = {b['id']: b['kind'] for b in m['bays']}
    links = m['links']
    touching = {}
    out_of, into = {}, {}
    for l in links:
        inter = bays.get(l.get('bay')) == 'interbay'
        for nid in (l['from'], l['to']):
            touching.setdefault(nid, []).append(inter)
        out_of.setdefault(l['from'], []).append(l)
        into.setdefault(l['to'], []).append(l)
    node_z = {nid: (INTER_Z if all(touching.get(nid, [False])) else INTRA_Z) for nid in nodes}

    out_links = []
    curved = straight_fallback = 0
    for l in links:
        a, b = nodes[l['from']], nodes[l['to']]
        za, zb = node_z[a['id']], node_z[b['id']]
        rec = {'id': l['id'], 'from': l['from'], 'to': l['to'], 'bay': l.get('bay'), 'length': l.get('length'), 'curve': bool(l.get('curve')),
               'z': [za, zb]}
        if l.get('curve'):
            # 곡선: 앞 링크(들어오는) · 뒤 링크(나가는)의 현 방향을 접선으로 쓰는 3차 에르미트 곡선. 앞뒤도 곡선이면 그 곡선의 현 방향을 쓴다
            # (곡선이 연달아 이어진 구간도 매끈하게). 앞뒤 링크가 없으면 직선
            pts = None
            ins = into.get(l['from'], [])
            outs = out_of.get(l['to'], [])
            if ins and outs:
                pi, po = nodes[ins[0]['from']], nodes[outs[0]['to']]
                d_in = unit(a['x'] - pi['x'], a['y'] - pi['y'])
                d_out = unit(po['x'] - b['x'], po['y'] - b['y'])
                chord = math.hypot(b['x'] - a['x'], b['y'] - a['y'])
                # 곡선끼리 이어진 점은 두 현 방향의 평균을 접선으로(Catmull-Rom). 이웃 곡선의 현 방향만 쓰면 짧은 곡선이 이어진 곳에서
                # 접선이 뒤를 향해(현과 내적 -0.37) 한 구간에 32°씩 꺾였다(곡선 8개 — 2026-11-13 측정)
                d_self = unit(b['x'] - a['x'], b['y'] - a['y'])
                if d_self and d_in and ins[0].get('curve'):
                    d_in = unit(d_in[0] + d_self[0], d_in[1] + d_self[1]) or d_self
                if d_self and d_out and outs[0].get('curve'):
                    d_out = unit(d_out[0] + d_self[0], d_out[1] + d_self[1]) or d_self
                if d_in and d_out and chord > 0:
                    # 접선 크기: 두 접선 사이 각 θ 의 원호에 맞춘 값 4R·tan(θ/4), R = 현 / (2·sin(θ/2)). 예전처럼 현 길이로 고정하면
                    # 크게 도는 곡선(U자 등)이 끝에서 찌그러져 한 구간에 61°씩 꺾였다(곡선 951개 중 16개 — 2026-11-13 측정)
                    cos_t = max(-1.0, min(1.0, d_in[0] * d_out[0] + d_in[1] * d_out[1]))
                    theta = math.acos(cos_t)
                    if theta < math.radians(5):
                        k = chord
                    else:
                        radius = chord / (2 * math.sin(theta / 2))
                        k = 4 * radius * math.tan(theta / 4)
                    n_pts = CURVE_POINTS if theta <= math.radians(100) else CURVE_POINTS_TIGHT
                    pts = []
                    for i in range(n_pts):
                        t = i / (n_pts - 1)
                        h00, h10, h01, h11 = 2 * t**3 - 3 * t**2 + 1, t**3 - 2 * t**2 + t, -2 * t**3 + 3 * t**2, t**3 - t**2
                        x = h00 * a['x'] + h10 * k * d_in[0] + h01 * b['x'] + h11 * k * d_out[0]
                        y = h00 * a['y'] + h10 * k * d_in[1] + h01 * b['y'] + h11 * k * d_out[1]
                        pts.append([round(x, 1), round(y, 1), round(za + (zb - za) * t, 1)])
            if pts:
                rec['points'] = pts
                curved += 1
            else:
                straight_fallback += 1
        out_links.append(rec)

    link_by_id = {l['id']: l for l in links}

    def port_rec(p):
        kind = p.get('type') or ''
        rec = {'id': p['id'], 'type': kind, 'equipment': p.get('equipment'), 'link': p.get('link'), 'distance': p.get('distance'),
               'x': p['x'], 'y': p['y'], 'z': PORT_Z}
        l = link_by_id.get(p.get('link'))
        if kind in ('UTB', 'LSTB', 'RSTB') and l:
            a, b = nodes[l['from']], nodes[l['to']]
            length = l.get('length') or math.hypot(b['x'] - a['x'], b['y'] - a['y'])
            f = min(1.0, max(0.0, (p.get('distance') or 0) / length)) if length else 0.0
            rail_z = node_z[a['id']] + (node_z[b['id']] - node_z[a['id']]) * f
            rec['z'] = round(rail_z - BUFFER_BELOW_RAIL, 1)
            d = unit(b['x'] - a['x'], b['y'] - a['y'])
            if d and kind in ('LSTB', 'RSTB'):
                # 진행 방향 왼쪽 법선(-dy, dx) — 맵 좌표(위에서 보기, y 위)
                side = 1 if kind == 'LSTB' else -1
                rec['x'] = round(p['x'] - d[1] * SIDE_BUFFER_OFFSET * side, 1)
                rec['y'] = round(p['y'] + d[0] * SIDE_BUFFER_OFFSET * side, 1)
        return rec

    out = {
        'schemaVersion': 1,
        'unit': 'mm',
        'kind': 'map3d',
        'source': {'railMap': m.get('source'), 'generatedAt': datetime.now(timezone.utc).isoformat(timespec='seconds'),
                   'generator': 'bench/map3d/build_map3d.py'},
        'bounds': m.get('bounds'),
        'assumptions': [
            f'레일 높이(임의): 베이 간 링크 {INTER_Z:.0f} mm · 베이 안 링크 {INTRA_Z:.0f} mm, 경계 노드는 {INTRA_Z:.0f} mm(베이 간 링크는 경사)',
            f'곡선 링크: 앞뒤 링크 현 방향을 접선으로 한 3차 에르미트 {CURVE_POINTS}점(100° 넘게 돌면 {CURVE_POINTS_TIGHT}점), 접선 크기는 원호에 맞춤(근사, 원본은 곡선 여부만)',
            f'장비 높이(임의): TOOL_GROUP 해시로 {EQ_MIN}~{EQ_MAX} mm({EQ_STEP} 단위), 바닥에 세움',
            f'포트 높이(임의): 장비 로드포트(EQPPort) {PORT_Z:.0f} mm, 레일 아래 · 옆 선반(UTB · LSTB · RSTB) 레일 높이 - {BUFFER_BELOW_RAIL:.0f} mm, '
            f'옆 선반은 진행 방향 왼쪽(L) · 오른쪽(R)으로 {SIDE_BUFFER_OFFSET:.0f} mm 비켜 둠',
        ],
        'nodes': [{'id': n['id'], 'x': n['x'], 'y': n['y'], 'z': node_z[n['id']]} for n in m['nodes']],
        'links': out_links,
        'equipment': [{'id': e['id'], 'toolGroup': e.get('toolGroup'), 'x': e['x'], 'y': e['y'], 'width': e['width'], 'depth': e['height'],
                       'height': eq_height(e.get('toolGroup'))} for e in m['equipment']],
        'ports': [port_rec(p) for p in m['ports'] if p.get('x') is not None and p.get('y') is not None],
        'vehicleTypes': m.get('vehicleTypes', []),
        'stations': stations_of(stations_path, m, node_z),
        'stats': {'nodes': len(m['nodes']), 'links': len(links), 'curvedLinks': curved, 'curveStraightFallback': straight_fallback,
                  'interbayNodes': sum(1 for z in node_z.values() if z == INTER_Z), 'equipment': len(m['equipment']), 'ports': len(m['ports'])},
    }
    if transfer_speed:
        out['demo'] = {'transferSpeed': transfer_speed}
    if out['stations'] is None:
        del out['stations']
    else:
        out['stats']['stations'] = len(out['stations'])
    json.dump(out, open(dst, 'w', encoding='utf-8'), ensure_ascii=False, separators=(',', ':'))
    print(json.dumps(out['stats']))


def stations_of(path, m, node_z):
    """정거장 목록 → [{name, node, port, x, y, z, link, offset}] (좌표 = 포트 링크 끝 노드, link · offset = 포트 자리 — 차가 서는 곳). 맵에 없는 노드 · 포트는 멈춘다"""
    if not path:
        return None
    doc = json.load(open(path, encoding='utf-8'))
    nodes = {n['id']: n for n in m['nodes']}
    ports = {p['id']: p for p in m['ports']}
    out = []
    for s in doc['stations']:
        n = nodes.get(s['node'])
        p = ports.get(s['port'])
        if n is None or p is None:
            raise SystemExit(f"정거장 {s.get('name')}: 맵에 없는 노드 · 포트 — 같은 맵으로 만든 목록인지 확인")
        rec = {'name': s['name'], 'node': s['node'], 'port': s['port'], 'x': n['x'], 'y': n['y'], 'z': node_z[s['node']]}
        # 차가 서는 자리 = 포트 링크 위 포트 거리(시연 생성기가 거기 선다). 화면은 link · offset 으로 그 자리를 구한다
        if p.get('link') is not None and p.get('distance') is not None:
            rec['link'] = p['link']
            rec['offset'] = p['distance']
        out.append(rec)
    return out


if __name__ == '__main__':
    args = sys.argv[1:]
    st = None
    if '--stations' in args:
        i = args.index('--stations')
        st = args[i + 1]
        del args[i:i + 2]
    ts = None
    if '--transfer-speed' in args:
        i = args.index('--transfer-speed')
        ts = float(args[i + 1])
        del args[i:i + 2]
    main(args[0], args[1], st, ts)

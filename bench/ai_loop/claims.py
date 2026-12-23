#!/usr/bin/env python3
"""CHORE-1114 · ⑤⑥ AI 가 쓴 보고서(결과서 겸 다음 실험 제안서)를 코드로 검증한다. 표준 라이브러리만 쓴다.

왜: AI 가 "병목은 DB, CPU 13.2코어" 라고 썼을 때 그 13.2 가 실제 측정값인지 사람이 매번 확인할 수는 없다.
    보고서 끝의 ```json loop-claims 블록에 "어느 값을 근거로 삼았는지"를 경로로 적게 하고, 여기서 실제 값과 대조한다.
    하나라도 틀리면 통과하지 못하고(loop.py 가 오류 목록을 AI 에게 돌려줘 고치게 한다), 통과한 보고서만 실험 폴더에 게시된다.

검사 항목(오류 = 게시 불가):
  1. 읽기 좋은 모양: `**한 줄 결론**` 줄 · 필수 절(현재 문제 · 이전 실험 · 병목 · 다음 실험 제안) · 본문 70줄 이내(빈 줄 제외, 근거 숫자 절 앞까지)
  2. loop-claims 블록이 JSON 으로 읽히고 round 가 이번 회차와 같다
  3. goal.met(목표 달성 여부)이 true/false 로 적혀 있다 · bottleneck.stage 가 8구간 중 하나이거나 none · resolved 가 구간 이름
  4. claims 의 모든 값이 실제 값과 맞다 — evidence.json 경로 인용은 그 값과, series 인용은 보관본에서 다시 계산한 값과
  5. 병목 근거(for = bottleneck)가 서로 다른 출처 2개 이상
  6. proposals 가 1~2개이고, 각 안에 change(무엇을 얼마로) · effect(기대 효과) · expect(핵심 지표 예상 수치) — 다음 회차가 expect 를 채점한다
경고(게시는 되지만 보고서 끝 검증 요약에 남는다):
  - 현재 문제 · 이전 실험 · 병목 절의 본문 숫자 중 증거 묶음 · claims 어디에도 없는 것(세 자리 이상 유효 숫자)

게시할 때는 근거 숫자 절을 본문에서 떼어 `<회차>-근거.json` 으로 따로 둔다(split_report). 사람이 읽는 문서에는 본문과 검증 요약만 남는다.
"""
from __future__ import annotations

import json
import re
from decimal import Decimal
from pathlib import Path

import evidence as ev_mod
import series as sx

REQUIRED_SECTIONS = ('현재 문제', '이전 실험', '병목', '다음 실험 제안')
MEASURED_SECTIONS = ('현재 문제', '이전 실험', '병목')                  # 이 절의 숫자는 측정값이어야 한다(경고 검사 대상)
CLAIMS_SECTION = '근거 숫자'                                           # 이 제목의 절부터는 본문이 아니다(게시할 때 뗀다)
HEADLINE = '**한 줄 결론**'
MAX_BODY_LINES = 70                                                    # 본문 상한(빈 줄 제외). 긴 보고서는 읽히지 않는다
MAX_PROPOSALS = 2
BLOCK_RE = re.compile(r'```json\s+loop-claims\s*\n(.*?)\n```', re.S)
HEADING_RE = re.compile(r'^(#{1,3})\s+(.*)$', re.M)
NUMBER_RE = re.compile(r'(?<![\w.:/\-])(\d[\d,]*(?:\.\d+)?)\s?(만|억|K|k|M)?(?![\w:/\-]|\.\d)')
UNIT_MULT = {None: 1, '만': 1e4, '억': 1e8, 'K': 1e3, 'k': 1e3, 'M': 1e6}
FIELDS_BY_KIND = {'gauge': ('avg', 'max'), 'total': ('total',)}
REL_TOLERANCE = 0.01          # 큰 수는 1% 안이면 같은 값으로 본다(1,430만 ↔ 14,297,461)


class ReportError(ValueError):
    pass


def decimals(value) -> int:
    """적은 값의 소수 자릿수. 0.35 → 2, 13.2 → 1, 194963 → 0."""
    exp = Decimal(str(value)).normalize().as_tuple().exponent
    return max(0, -exp)


def close(claimed: float, actual: float, extra_abs: float = 0.0) -> bool:
    """반올림해 적은 값이면 통과: 오차 ≤ max(적은 자릿수의 반 단위, 실제 값의 1%)."""
    if actual is None or claimed is None:
        return False
    tol = max(0.5 * 10 ** (-decimals(claimed)), REL_TOLERANCE * abs(actual), extra_abs)
    return abs(float(claimed) - float(actual)) <= tol + 1e-12


def extract_block(text: str) -> dict:
    m = BLOCK_RE.search(text)
    if not m:
        raise ReportError('보고서에 ```json loop-claims 블록이 없다')
    try:
        doc = json.loads(m.group(1))
    except ValueError as e:
        raise ReportError(f'loop-claims 블록이 JSON 이 아니다: {e}') from e
    if not isinstance(doc, dict):
        raise ReportError('loop-claims 블록은 JSON 객체여야 한다')
    return doc


def sections(text: str) -> list[tuple[str, str]]:
    """[(제목, 본문)] — #, ##, ### 제목 기준."""
    marks = list(HEADING_RE.finditer(text))
    return [(m.group(2).strip(), text[m.end():marks[i + 1].start() if i + 1 < len(marks) else len(text)])
            for i, m in enumerate(marks)]


def split_report(text: str) -> tuple[str, str]:
    """(사람이 읽는 본문, 근거 숫자 절). 제목에 '근거 숫자' 가 들어간 절부터 뒤가 근거다. 그런 절이 없으면 loop-claims 블록부터."""
    for m in HEADING_RE.finditer(text):
        if CLAIMS_SECTION in m.group(2):
            return text[:m.start()].rstrip() + '\n', text[m.start():]
    m = BLOCK_RE.search(text)
    return (text[:m.start()].rstrip() + '\n', text[m.start():]) if m else (text, '')


def body_lines(text: str) -> int:
    return sum(1 for line in split_report(text)[0].splitlines() if line.strip())


def _claim_source(claim: dict) -> str:
    if claim.get('ref') == 'series':
        return 'series/' + str((claim.get('spec') or {}).get('metric'))
    return '/'.join(str(claim.get('ref', '')).split('/')[:2])


def _actual(claim: dict, evidence: dict, archives: dict, windows: dict):
    """claim 의 실제 값. evidence 경로면 그 값, series 면 보관본에서 다시 계산."""
    ref = claim.get('ref')
    if ref == 'series':
        which = 'base' if claim.get('baseline') else 'cur'
        if not archives.get(which):
            raise ReportError(f'series 인용인데 {which} 보관본이 없다')
        stat = claim.get('stat')
        if stat not in sx.STATS:
            raise ReportError(f'stat 은 {sx.STATS} 중 하나: {stat!r}')
        rows = sx.group_stats(Path(archives[which]), claim.get('spec') or {}, windows.get(which))
        for row in rows:
            if row['key'] == claim.get('group'):
                return row[stat]
        raise ReportError(f"series 인용의 그룹이 없다: {claim.get('group')!r} (있는 그룹: {', '.join(r['key'] for r in rows[:12])})")
    value = ev_mod.resolve(evidence, str(ref))
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise ReportError(f'경로가 숫자가 아니다: {ref}')
    return value


def _numbers(node, out: set) -> None:
    if isinstance(node, bool):
        return
    if isinstance(node, (int, float)):
        out.add(float(node))
    elif isinstance(node, dict):
        for v in node.values():
            _numbers(v, out)
    elif isinstance(node, list):
        for v in node:
            _numbers(v, out)


def unverified_numbers(text: str, evidence: dict, claim_values: list[float]) -> list[str]:
    """측정값을 말하는 절의 본문 숫자 중, 증거 묶음 · claims 에 없는 것(유효 숫자 3자리 이상). 단위 환산 몇 가지는 허용한다."""
    known: set[float] = set()
    _numbers(evidence, known)
    known.update(float(v) for v in claim_values)
    variants = set()
    for k in known:
        variants.update((k, k * 100, k / 2 ** 20, k / 2 ** 30, k / 1e6, k / 1e3))
    body = re.sub(r'```.*?```', ' ', text, flags=re.S)
    body = re.sub(r'`[^`]*`', ' ', body)
    missing = []
    for title, content in sections(body):
        if not any(key in title for key in MEASURED_SECTIONS):
            continue
        for m in NUMBER_RE.finditer(content):
            raw, unit = m.group(1), m.group(2)
            digits = raw.replace(',', '').replace('.', '').lstrip('0')
            if len(digits) < 3:
                continue
            mult = UNIT_MULT[unit]
            value = float(raw.replace(',', '')) * mult
            half_unit = 0.5 * 10 ** (-decimals(raw.replace(',', ''))) * mult
            if not any(abs(value - k) <= max(half_unit, REL_TOLERANCE * abs(k)) for k in variants):
                missing.append(m.group(0).strip())
    return sorted(set(missing))


def check(text: str, evidence: dict, archives: dict | None = None, windows: dict | None = None) -> dict:
    """보고서 검증. {'ok', 'errors', 'warnings', 'claims': [...], 'block': {...}}."""
    archives, windows = archives or {}, windows or {}
    errors: list[str] = []
    warnings: list[str] = []
    titles = [t for t, _ in sections(text)]
    for need in REQUIRED_SECTIONS:
        if not any(need in t for t in titles):
            errors.append(f"필수 절이 없다: 제목에 '{need}' 가 들어간 절")
    if HEADLINE not in split_report(text)[0]:
        errors.append(f'{HEADLINE} 줄이 없다 — 목표 달성 여부 · 지금의 병목 · 다음에 할 일을 한 문장으로')
    lines = body_lines(text)
    if lines > MAX_BODY_LINES:
        errors.append(f'본문이 너무 길다: 빈 줄을 빼고 {lines}줄(상한 {MAX_BODY_LINES}줄). 배경 · 계산 과정 · 배제 목록을 덜어 낸다')
    try:
        block = extract_block(text)
    except ReportError as e:
        return {'ok': False, 'errors': errors + [str(e)], 'warnings': warnings, 'claims': [], 'block': None}

    if block.get('round') != evidence['round']['id']:
        errors.append(f"round 가 이번 회차와 다르다: {block.get('round')!r} (이번 회차 {evidence['round']['id']!r})")
    stages = set(evidence.get('stages') or {}) | {'none'}
    bottleneck = block.get('bottleneck') or {}
    if bottleneck.get('stage') not in stages:
        errors.append(f"bottleneck.stage 는 {sorted(stages)} 중 하나: {bottleneck.get('stage')!r}")
    if not str(bottleneck.get('summary', '')).strip():
        errors.append('bottleneck.summary(한 문장)가 비었다')
    goal = block.get('goal')
    if not isinstance(goal, dict) or not isinstance(goal.get('met'), bool):
        errors.append('goal.met 이 없다 — 목표 달성 여부를 true/false 로 적는다(못 미친 항목은 goal.missing)')
    bad_resolved = [x for x in (block.get('resolved') or []) if x not in stages - {'none'}]
    if bad_resolved:
        errors.append(f'resolved 는 구간 이름의 목록: {bad_resolved!r}')

    results, values = [], []
    for i, claim in enumerate(block.get('claims') or []):
        item = {'index': i, 'ref': claim.get('ref'), 'for': claim.get('for'), 'claimed': claim.get('value'), 'source': _claim_source(claim)}
        try:
            if not isinstance(claim.get('value'), (int, float)) or isinstance(claim.get('value'), bool):
                raise ReportError('value 가 숫자가 아니다')
            actual = _actual(claim, evidence, archives, windows)
            item['actual'] = actual
            item['ok'] = close(claim['value'], actual)
            values.append(actual)
            if not item['ok']:
                errors.append(f"claims[{i}] 값이 실제와 다르다: {item['source']} 적은 값 {claim['value']} · 실제 {actual}")
        except (ReportError, sx.SeriesError) as e:
            item['ok'] = False
            errors.append(f'claims[{i}] {e}')
        except (KeyError, IndexError, ValueError):
            item['ok'] = False
            errors.append(f"claims[{i}] 증거 묶음에 없는 경로: {claim.get('ref')}")
        results.append(item)
    if not results:
        errors.append('claims 가 비었다 — 근거 숫자를 하나도 인용하지 않았다')
    sources = {r['source'] for r in results if r.get('for') == 'bottleneck' and r['ok']}
    if len(sources) < 2:
        errors.append(f'병목 근거(for = bottleneck)가 서로 다른 출처 2개 이상이어야 한다(지금 {len(sources)}개)')

    key = evidence.get('key') or {}
    proposals = block.get('proposals') or []
    if not proposals:
        errors.append('proposals 가 비었다 — 다음 실험 제안이 없다')
    if len(proposals) > MAX_PROPOSALS:
        errors.append(f'proposals 가 {len(proposals)}개다 — 제안은 1개, 대안까지 {MAX_PROPOSALS}개')
    for i, p in enumerate(proposals):
        for field, meaning in (('title', '제안 한 줄'), ('change', '무엇을 얼마에서 얼마로'), ('effect', '기대 효과 한 문장')):
            if not str(p.get(field, '')).strip():
                errors.append(f'proposals[{i}] {field}({meaning})이 비었다')
        expects = p.get('expect') or []
        if not expects:
            errors.append(f'proposals[{i}] expect 가 비었다 — 다음 회차가 채점할 예상 수치가 없다')
        for j, e in enumerate(expects):
            row = key.get(e.get('metric'))
            if row is None:
                errors.append(f"proposals[{i}].expect[{j}] metric 은 핵심 지표 id({', '.join(key)}) 중 하나: {e.get('metric')!r}")
            elif e.get('field') not in FIELDS_BY_KIND[row['kind']]:
                errors.append(f"proposals[{i}].expect[{j}] field 는 {FIELDS_BY_KIND[row['kind']]} 중 하나: {e.get('field')!r}")
            if e.get('op') not in ev_mod.OPS:
                errors.append(f"proposals[{i}].expect[{j}] op 는 {list(ev_mod.OPS)} 중 하나: {e.get('op')!r}")
            if not isinstance(e.get('value'), (int, float)) or isinstance(e.get('value'), bool):
                errors.append(f'proposals[{i}].expect[{j}] value 가 숫자가 아니다')

    loose = unverified_numbers(text, evidence, values)
    if loose:
        warnings.append('본문에 있지만 증거 묶음 · claims 에서 찾지 못한 숫자: ' + ', '.join(loose[:40]))
    return {'ok': not errors, 'errors': errors, 'warnings': warnings, 'claims': results, 'block': block}


def footer(result: dict, evidence: dict, claims_file: str | None = None) -> str:
    """게시할 때 보고서 끝에 붙이는 검증 요약(코드가 쓴다)."""
    ok = sum(1 for c in result['claims'] if c['ok'])
    cat = evidence.get('catalog') or {}
    where = f' 목록은 `{claims_file}`.' if claims_file else ''
    lines = ['', '---', '', '## 검증 요약 (코드가 작성)', '',
             f"- 근거 숫자 {ok}/{len(result['claims'])}개가 실제 측정값과 일치(bench/ai_loop/claims.py).{where}",
             f"- 근거가 나온 보관본: 지표 {cat.get('metrics', '?')}종 · 계열 {cat.get('series', '?'):,}개 · 표본 {cat.get('samples', '?'):,}개."
             if isinstance(cat.get('series'), int) and isinstance(cat.get('samples'), int) else '- 근거가 나온 보관본: 지표 목록 없음.']
    if result['warnings']:
        lines += [f'- 경고: {w}' for w in result['warnings']]
    else:
        lines.append('- 본문 숫자 중 출처를 찾지 못한 것 없음.')
    return '\n'.join(lines) + '\n'

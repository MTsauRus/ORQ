#!/usr/bin/env python3
"""CHORE-1114 · 실험 AI 루프 — 사람이 쓴 실험 계획에서 시작해 AI 의 "결과서 겸 다음 실험 제안서"로 끝나는 한 바퀴를 잇는다.

  사람  ① 계획 작성(자유 형식)                      loop.py start --plan <계획.md>
  사람  ② 구성 · 로그 발생                          bench/kit 런처(끝에 after-run 을 부른다)
  코드  ③ 지표 수집 · 실제 구성 스냅샷              loop.py collect      → round.json · snapshot.json
  코드  ④ 증거 묶음 · 판정                          loop.py prepare      → evidence.json · briefing.md
  AI    ④⑤⑥ 비교 · 병목 분석 · 확정 · 수정안        loop.py analyze      → report.md
  코드  ⑤⑥ 근거 숫자 대조                           loop.py check        → check.json
  코드  게시                                        loop.py publish      → <실험 폴더>/<회차>-결과-및-제안.md · <회차>-근거.json
  (③ 뒤를 한 번에)                                  loop.py run
  사람  제안서 검토 → 다음 계획 → 다시 ①

사용 (프로젝트 루트):
  python bench/ai_loop/loop.py start --plan "docs/실험내역/<실험>/3차-계획.md"
  python bench/ai_loop/loop.py collect --run data/scratch/QA-915/launcher-logs/<ns>-run.json           # Prometheus 에서 새로 수집
  python bench/ai_loop/loop.py collect --archive data/obs-archive/<폴더> --key-metrics data/key-metrics/<파일>.json   # 이미 보관한 실험
  python bench/ai_loop/loop.py run                       # prepare → analyze → check(틀리면 AI 에게 돌려 최대 3회) → publish
  python bench/ai_loop/loop.py status

- 기계 산출물은 data/ai-loop/<실험>/<회차>/ 에만 쓴다(data/ 는 Git 추적 안 함). 실험 폴더에는 검증을 통과한 보고서만 게시한다.
- AI 실행기: --runner claude(기본, `claude -p` 헤드리스) · manual(briefing.md 를 다른 에이전트 · 사람이 수행하고 report.md 를 두면 이어 간다).
- AI 가 분석 중에 부르는 도구: series · labels · metrics (보관본을 그룹별 통계로 줄여 준다. series.py).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))
import claims as claims_mod  # noqa: E402
import evidence as ev_mod  # noqa: E402
import series as sx  # noqa: E402
import snapshot as snap_mod  # noqa: E402

DATA = ROOT / 'data' / 'ai-loop'
OBS = ROOT / 'bench' / 'obs'
PROCEDURE = HERE / '분석-절차.md'
GOAL = HERE / '목표.md'                 # 실험 폴더에 목표.md 가 있으면 그 파일이 우선
REPORT_SUFFIX = '-결과-및-제안.md'
CLAIMS_SUFFIX = '-근거.json'
SAFE_ID_RE = re.compile(r'[^0-9A-Za-z가-힣_.-]+')
PLAN_TAIL_RE = re.compile(r'[-_ ]?(실험)?계획$')
ANALYST_TOOLS = 'Read,Glob,Grep,Write,Edit,Bash'


# ── 상태 ────────────────────────────────────────────────────────────────────────────────
def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def rel(path: Path) -> str:
    try:
        return Path(path).resolve().relative_to(ROOT).as_posix()
    except ValueError:
        return Path(path).resolve().as_posix()


def abspath(text: str) -> Path:
    p = Path(text)
    return p if p.is_absolute() else ROOT / p


def round_id_from_plan(plan: Path) -> str:
    stem = PLAN_TAIL_RE.sub('', plan.stem) or plan.stem
    return SAFE_ID_RE.sub('-', stem).strip('-') or 'round'


def read_json(path: Path, default=None):
    return json.loads(path.read_text(encoding='utf-8')) if path.exists() else default


def write_json(path: Path, doc) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + '\n', encoding='utf-8', newline='\n')


class Round:
    """회차 하나 = data/ai-loop/<실험>/<회차>/. round.json 이 상태다."""

    def __init__(self, directory: Path):
        self.dir = Path(directory)
        self.doc = read_json(self.dir / 'round.json')
        if self.doc is None:
            raise SystemExit(f'회차가 없다: {self.dir} (먼저 loop.py start --plan <계획.md>)')

    def save(self, **changes) -> None:
        self.doc.update(changes)
        self.doc.setdefault('history', []).append({'at': now_iso(), 'set': sorted(changes)})
        write_json(self.dir / 'round.json', self.doc)

    def path(self, key: str) -> Path | None:
        return abspath(self.doc[key]) if self.doc.get(key) else None

    @property
    def id(self) -> str:
        return self.doc['id']

    @property
    def exp_dir(self) -> Path:
        return abspath(self.doc['exp_dir'])

    def info(self) -> dict:
        """evidence.build 에 넘기는 모양."""
        return {'id': self.id, 'archive': self.path('archive'), 'key_metrics': self.path('key_metrics'),
                'snapshot': read_json(self.dir / 'snapshot.json')}


def current_round(a: argparse.Namespace) -> Round:
    if getattr(a, 'round_dir', None):
        return Round(abspath(a.round_dir))
    cur = read_json(DATA / 'current.json')
    if not cur:
        raise SystemExit('열린 회차가 없다. loop.py start --plan <계획.md> 로 시작하거나 --round-dir 를 준다.')
    return Round(abspath(cur['round_dir']))


def sibling_rounds(r: Round) -> list[Round]:
    """같은 실험의 회차 전부, 시작 순."""
    out = []
    for d in sorted(p for p in r.dir.parent.iterdir() if (p / 'round.json').exists()):
        out.append(Round(d))
    return sorted(out, key=lambda x: x.doc.get('startedAt', ''))


def previous_round(r: Round) -> Round | None:
    """이 회차보다 먼저 시작했고 수집까지 끝난 가장 가까운 회차."""
    earlier = [x for x in sibling_rounds(r)
               if x.id != r.id and x.doc.get('startedAt', '') <= r.doc.get('startedAt', '') and x.doc.get('archive') and x.doc.get('key_metrics')]
    return earlier[-1] if earlier else None


# ── ① 시작 ─────────────────────────────────────────────────────────────────────────────
def cmd_start(a: argparse.Namespace) -> int:
    plan = abspath(a.plan)
    if not plan.exists():
        raise SystemExit(f'계획 문서가 없다: {plan}')
    exp_dir = abspath(a.exp) if a.exp else plan.parent
    rid = SAFE_ID_RE.sub('-', a.round).strip('-') if a.round else round_id_from_plan(plan)
    directory = DATA / SAFE_ID_RE.sub('-', exp_dir.name) / rid
    if (directory / 'round.json').exists() and not a.force:
        raise SystemExit(f'이미 있는 회차: {rel(directory)} (다시 열려면 --force, 다른 이름은 --round)')
    doc = {'tool': 'ai_loop', 'version': 1, 'id': rid, 'exp': exp_dir.name, 'exp_dir': rel(exp_dir), 'plan': rel(plan),
           'startedAt': a.started_at or now_iso(), 'state': 'started', 'history': []}
    write_json(directory / 'round.json', doc)
    write_json(DATA / 'current.json', {'round_dir': rel(directory), 'id': rid, 'exp': exp_dir.name, 'openedAt': now_iso()})
    print(f'회차 시작: {exp_dir.name} / {rid}')
    print(f'  계획   : {rel(plan)}')
    print(f'  작업 폴더: {rel(directory)}')
    print('  다음   : 실험을 돌린다 → loop.py collect … → loop.py run')
    return 0


# ── ③ 수집 ─────────────────────────────────────────────────────────────────────────────
def _run_tool(args: list[str]) -> tuple[int, str]:
    proc = subprocess.run([sys.executable, '-X', 'utf8', *args], cwd=ROOT, capture_output=True, text=True, encoding='utf-8', errors='replace')
    return proc.returncode, (proc.stdout or '') + (proc.stderr or '')


def cmd_collect(a: argparse.Namespace) -> int:
    r = current_round(a)
    label = a.label or f'{r.doc["exp"]}-{r.id}'
    when: list[str] = []
    if a.run:
        when = ['--run', a.run]
    elif a.start:
        when = ['--start', a.start] + (['--end', a.end] if a.end else [])
    archive = abspath(a.archive) if a.archive else None
    key_metrics = abspath(a.key_metrics) if a.key_metrics else None
    if (archive is None or key_metrics is None) and not when:
        raise SystemExit('--archive 와 --key-metrics 를 둘 다 주거나, 새로 수집할 구간(--run 또는 --start/--end)을 준다.')
    if key_metrics is None:
        code, out = _run_tool([str(OBS / 'key_metrics.py'), 'record', *when, '--label', label, '--note', f'ai-loop {r.doc["exp"]} {r.id}'])
        m = re.search(r'^saved: (.+)$', out, re.M)
        if not m:
            print(out[-2000:])
            raise SystemExit('핵심 지표 기록 실패(bench/obs/key_metrics.py). 관측기(Prometheus)에 닿는지 확인한다.')
        key_metrics = abspath(m.group(1).strip())
        print(f'  핵심 지표: {rel(key_metrics)}' + ('' if code == 0 else ' (일부 지표 질의 오류)'))
    key_doc = ev_mod.load_json(key_metrics)
    full, active = ev_mod.round_window(key_doc)
    if archive is None:
        iso = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')  # noqa: E731
        code, out = _run_tool([str(OBS / 'archive_experiment.py'), '--start', iso(full[0] - 120), '--end', iso(full[1] + 60), '--label', label])
        m = re.search(r'^archive: (.+)$', out, re.M)
        if not m:
            print(out[-2000:])
            raise SystemExit('지표 보관 실패(bench/obs/archive_experiment.py).')
        archive = abspath(m.group(1).strip())
        print(f'  보관본  : {rel(archive)}' + ('' if code == 0 else ' (일부 지표 실패 — manifest.json 확인)'))
    if not (archive / 'summary.json').exists():
        raise SystemExit(f'보관본에 summary.json 이 없다: {archive}')
    snapshot = snap_mod.build(archive, active, [abspath(p) for p in a.env_file or []])
    write_json(r.dir / 'snapshot.json', snapshot)
    r.save(archive=rel(archive), key_metrics=rel(key_metrics), label=key_doc.get('label'), state='collected')
    gen = snapshot['generator']
    print(f'수집 완료: {r.doc["exp"]} / {r.id}')
    print(f'  보관본  : {rel(archive)}')
    print(f'  핵심 지표: {rel(key_metrics)}')
    print(f'  실제 구성: host 라벨 {len(snapshot["hosts"])}개 · 발생 {gen["vehicles"]}대 · 노출된 설정 {len(snapshot["knobs"])}종 → {rel(r.dir / "snapshot.json")}')
    return 0


# ── ④ 증거 묶음 ─────────────────────────────────────────────────────────────────────────
def _baseline(r: Round, choice: str | None) -> Round | None:
    if choice == 'none':
        return None
    if choice:
        match = [x for x in sibling_rounds(r) if x.id == choice]
        if not match:
            raise SystemExit(f'비교 회차가 없다: {choice} (있는 회차: {", ".join(x.id for x in sibling_rounds(r))})')
        return match[0]
    return previous_round(r)


def _tool_prefix(r: Round) -> str:
    path = (HERE / 'loop.py').as_posix()
    return f'python -X utf8 "{path}"' if ' ' in path else f'python -X utf8 {path}'


def goal_path(r: Round) -> Path:
    local = r.exp_dir / '목표.md'
    return local if local.exists() else GOAL


def goal_text(r: Round) -> str:
    """목표 문서의 본문(맨 위 제목 · 변경 로그 줄은 뗀다). 안내에 그대로 실어 AI 가 따로 읽을 권한이 없어도 되게 한다."""
    path = goal_path(r)
    if not path.exists():
        return ''
    lines = [ln for ln in path.read_text(encoding='utf-8').splitlines() if not ln.startswith('> ') and not ln.startswith('# ')]
    return '\n'.join(lines).strip()


def briefing(r: Round, base: Round | None, code_dirs: list[Path], errors: list[str] | None = None) -> str:
    """회차별 안내 — 분석-절차.md 뒤에 붙여 AI 에게 준다."""
    tool = _tool_prefix(r)
    rd = r.dir.as_posix()
    prev_reports = sorted(p.name for p in r.exp_dir.glob(f'*{REPORT_SUFFIX}'))
    lines = ['# 이번 회차 안내', '',
             f'- 실험: {r.doc["exp"]} · 회차 id: `{r.id}` · 비교 회차: `{base.id if base else "없음(첫 회차)"}`',
             f'- 회차 폴더(작업 위치): `{rd}`',
             f'- 증거 묶음: `{rd}/evidence.json`',
             f'- 실험 계획(사람이 씀): `{r.path("plan").as_posix()}`',
             f'- 실험 폴더(이전 회차 보고서): `{r.exp_dir.as_posix()}`' + (f' — {", ".join(prev_reports)}' if prev_reports else ' — 이전 보고서 없음'),
             '- 코드 폴더: ' + (', '.join(f'`{p.as_posix()}`' for p in code_dirs) if code_dirs else '없음'),
             f'- 보고서를 쓸 곳: `{rd}/report.md`', '', '## 도구 명령', '',
             '**아래 줄을 글자 그대로 쓴다**(절대 경로 그대로, 앞에 `cd` 를 붙이지 않고, `&&` 로 잇지 않고, 한 번에 명령 하나).',
             '이 형태만 실행이 허용돼 있다. 경로를 상대 경로로 바꾸거나 따옴표를 더하면 거부된다.', '',
             f'- `{tool} series --round-dir {rd} --metric <지표> [옵션]`',
             f'- `{tool} labels --round-dir {rd} --metric <지표>`',
             f'- `{tool} metrics --round-dir {rd} [--grep <글자>]`', '']
    goal = goal_text(r)
    if goal:
        lines += ['# 목표 — 모든 판단의 기준', '', goal, '']
    if errors:
        lines += ['## 반려 사유 — 직전에 쓴 report.md 가 검증을 통과하지 못했다', '',
                  '아래를 고쳐 report.md 를 다시 쓴다. 숫자가 틀렸으면 증거 묶음 · series 에서 다시 확인한다.', '']
        lines += [f'- {e}' for e in errors]
        lines.append('')
    return '\n'.join(lines)


def cmd_prepare(a: argparse.Namespace) -> int:
    r = current_round(a)
    if not r.doc.get('archive'):
        raise SystemExit('아직 수집하지 않았다. loop.py collect 를 먼저.')
    base = _baseline(r, a.baseline)
    prev_claims = read_json(base.dir / 'claims.json') if base else None
    evidence = ev_mod.build(r.info(), base.info() if base else None, prev_claims, a.tolerance)
    evidence['round']['exp'] = r.doc['exp']
    evidence['round']['plan'] = r.doc['plan']
    write_json(r.dir / 'evidence.json', evidence)
    code_dirs = [abspath(p) for p in a.code_dir or r.doc.get('code_dirs') or []]
    (r.dir / 'briefing.md').write_text(briefing(r, base, code_dirs), encoding='utf-8', newline='\n')
    r.save(baseline=base.id if base else None, baseline_dir=rel(base.dir) if base else None,
           code_dirs=[rel(p) for p in code_dirs], goal=rel(goal_path(r)) if goal_path(r).exists() else None, state='prepared')
    v = evidence['verdict']
    size = (r.dir / 'evidence.json').stat().st_size
    cat = evidence.get('catalog') or {}
    print(f'증거 묶음: {rel(r.dir / "evidence.json")} ({size / 1024:.0f} KB) ← 보관본 지표 {cat.get("metrics")}종 · 표본 {cat.get("samples"):,}개')
    print(f'  비교 회차: {base.id if base else "없음"}' + (f' · 판정 {v["counts"]}' if v.get('counts') else ''))
    print('  안전 조건: ' + ' · '.join(f'{g["id"]} {g["state"]}' for g in v['guardrails']))
    if evidence.get('prev'):
        print('  지난 제안 채점: ' + ' · '.join(f'{g["id"]} {g["result"]}' for g in evidence['prev']['grades']))
    return 0


# ── ④⑤⑥ AI 분석 ────────────────────────────────────────────────────────────────────────
def analyst_command(r: Round, prompt: str, model: str | None) -> list[str]:
    """`claude -p` 헤드리스 명령. 읽기는 회차 폴더 · 실험 폴더 · 코드 폴더로, 실행은 이 도구의 series · labels · metrics 로만 묶는다."""
    exe = shutil.which('claude')
    if not exe:
        raise SystemExit('claude CLI 를 찾지 못했다. --runner manual 로 briefing.md 를 다른 에이전트에게 맡긴다.')
    tool = _tool_prefix(r)
    cmd = [exe, '-p', prompt, '--safe-mode', '--output-format', 'json', '--permission-mode', 'acceptEdits', '--permission-prompts', 'none',
           '--tools', ANALYST_TOOLS, '--allowedTools', *[f'Bash({tool} {sub}:*)' for sub in ('series', 'labels', 'metrics')],
           '--add-dir', str(r.exp_dir), *[str(abspath(p)) for p in r.doc.get('code_dirs') or []]]
    if model:
        cmd += ['--model', model]
    return cmd


def cmd_analyze(a: argparse.Namespace, errors: list[str] | None = None) -> int:
    r = current_round(a)
    if not (r.dir / 'evidence.json').exists():
        raise SystemExit('증거 묶음이 없다. loop.py prepare 를 먼저.')
    base = Round(abspath(r.doc['baseline_dir'])) if r.doc.get('baseline_dir') else None
    code_dirs = [abspath(p) for p in r.doc.get('code_dirs') or []]
    brief = briefing(r, base, code_dirs, errors)
    (r.dir / 'briefing.md').write_text(brief, encoding='utf-8', newline='\n')
    report = r.dir / 'report.md'
    if a.runner == 'manual':
        if report.exists() and not errors:
            print(f'report.md 가 있다 — 그대로 검증으로 넘어간다: {rel(report)}')
            return 0
        print('AI 실행기 manual: 아래 두 파일을 에이전트(또는 사람)에게 주고 report.md 를 받는다.')
        print(f'  절차: {rel(PROCEDURE)}')
        print(f'  안내: {rel(r.dir / "briefing.md")}')
        print(f'  결과: {rel(report)}  ← 여기에 쓰면 loop.py run --runner manual 로 이어 간다')
        return 2
    prompt = PROCEDURE.read_text(encoding='utf-8') + '\n\n' + brief
    cmd = analyst_command(r, prompt, a.model)
    started = now_iso()
    try:
        proc = subprocess.run(cmd, cwd=r.dir, capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=a.timeout)
    except subprocess.TimeoutExpired:
        raise SystemExit(f'AI 분석이 {a.timeout}초 안에 끝나지 않았다.')
    try:
        result = json.loads(proc.stdout)
    except ValueError:
        result = {'is_error': True, 'result': (proc.stdout or proc.stderr or '')[-2000:]}
    log = {'startedAt': started, 'endedAt': now_iso(), 'exit': proc.returncode, 'model': a.model,
           **{k: result.get(k) for k in ('is_error', 'num_turns', 'duration_ms', 'total_cost_usd', 'permission_denials', 'result')}}
    runs = read_json(r.dir / 'analyst.json', [])
    write_json(r.dir / 'analyst.json', runs + [log])
    if result.get('is_error') or proc.returncode != 0:
        print(f'AI 실행 실패: {str(result.get("result"))[:400]}')
        print('  로그인이 안 됐으면 `claude auth login` 뒤 다시, 또는 --runner manual.')
        return 1
    if not report.exists():
        print(f'AI 가 report.md 를 쓰지 않았다. 응답: {str(result.get("result"))[:400]}')
        return 1
    r.save(state='analyzed')
    print(f'AI 분석 완료: {rel(report)} ({result.get("num_turns")}턴 · {(result.get("duration_ms") or 0) / 1000:.0f}초)')
    return 0


# ── ⑤⑥ 검증 · 게시 ──────────────────────────────────────────────────────────────────────
def _check(r: Round) -> dict:
    report = r.dir / 'report.md'
    if not report.exists():
        raise SystemExit(f'report.md 가 없다: {rel(report)}')
    evidence = read_json(r.dir / 'evidence.json')
    archives = {'cur': r.path('archive')}
    windows = {'cur': ev_mod.round_window(ev_mod.load_json(r.path('key_metrics')))[1]}
    if r.doc.get('baseline_dir'):
        base = Round(abspath(r.doc['baseline_dir']))
        archives['base'] = base.path('archive')
        windows['base'] = ev_mod.round_window(ev_mod.load_json(base.path('key_metrics')))[1]
    result = claims_mod.check(report.read_text(encoding='utf-8'), evidence, archives, windows)
    write_json(r.dir / 'check.json', {'checkedAt': now_iso(), **{k: result[k] for k in ('ok', 'errors', 'warnings', 'claims')}})
    return result


def cmd_check(a: argparse.Namespace) -> int:
    r = current_round(a)
    result = _check(r)
    ok = sum(1 for c in result['claims'] if c['ok'])
    print(f'검증 {"통과" if result["ok"] else "반려"}: 근거 숫자 {ok}/{len(result["claims"])} 일치 · 오류 {len(result["errors"])} · 경고 {len(result["warnings"])}')
    for e in result['errors']:
        print(f'  오류: {e}')
    for w in result['warnings']:
        print(f'  경고: {w}')
    return 0 if result['ok'] else 1


def cmd_publish(a: argparse.Namespace) -> int:
    r = current_round(a)
    result = _check(r)
    if not result['ok']:
        print('검증을 통과하지 못한 보고서는 게시하지 않는다. loop.py check 로 오류를 본다.')
        return 1
    evidence = read_json(r.dir / 'evidence.json')
    target = r.exp_dir / f'{r.id}{REPORT_SUFFIX}'
    claims_file = r.exp_dir / f'{r.id}{CLAIMS_SUFFIX}'
    body, _ = claims_mod.split_report((r.dir / 'report.md').read_text(encoding='utf-8'))
    target.write_text(body.rstrip() + '\n' + claims_mod.footer(result, evidence, claims_file.name), encoding='utf-8', newline='\n')
    write_json(claims_file, {**result['block'], 'checked': [{k: c.get(k) for k in ('ref', 'source', 'for', 'claimed', 'actual', 'ok')}
                                                           for c in result['claims']]})
    write_json(r.dir / 'claims.json', result['block'])
    r.save(report=rel(target), state='published', bottleneck=result['block'].get('bottleneck'),
           goal_met=(result['block'].get('goal') or {}).get('met'))
    cur = read_json(DATA / 'current.json')
    if cur and abspath(cur['round_dir']) == r.dir:
        (DATA / 'current.json').unlink()
    b = result['block'].get('bottleneck') or {}
    goal = result['block'].get('goal') or {}
    print(f'게시: {rel(target)} (근거 {rel(claims_file)})')
    print('  목표: ' + ('달성' if goal.get('met') else '미달' + (' — ' + ' · '.join(goal.get('missing') or []) if goal.get('missing') else '')))
    print(f'  병목: {b.get("stage")} — {b.get("summary")}')
    for p in result['block'].get('proposals', []):
        print(f'  제안 {p.get("id")}: {p.get("title")} → {p.get("effect")}')
    print('  루프 끝. 사람이 이 문서를 검토해 다음 계획을 쓰고 loop.py start 로 다시 시작한다.')
    return 0


def cmd_run(a: argparse.Namespace) -> int:
    """prepare → (analyze → check) × 최대 attempts → publish."""
    code = cmd_prepare(a)
    if code:
        return code
    errors = None
    for attempt in range(1, a.attempts + 1):
        code = cmd_analyze(a, errors)
        if code:
            return code
        result = _check(current_round(a))
        ok = sum(1 for c in result['claims'] if c['ok'])
        print(f'검증 {attempt}회차: {"통과" if result["ok"] else "반려"} (근거 숫자 {ok}/{len(result["claims"])} · 오류 {len(result["errors"])})')
        if result['ok']:
            return cmd_publish(a)
        errors = result['errors']
        if a.runner == 'manual':
            cmd_analyze(a, errors)
            return 1
    print(f'{a.attempts}회 안에 검증을 통과하지 못했다. 오류: ' + ' / '.join(errors or []))
    return 1


def cmd_after_run(a: argparse.Namespace) -> int:
    """런처(ops814-run.ps1)가 실험 끝에 부른다. 열린 회차가 없으면 아무것도 하지 않는다."""
    if not read_json(DATA / 'current.json'):
        print('ai-loop: 열린 회차가 없어 건너뛴다(계획을 먹이려면 loop.py start --plan <계획.md>).')
        return 0
    code = cmd_collect(a)
    return code or cmd_run(a)


def cmd_status(a: argparse.Namespace) -> int:
    cur = read_json(DATA / 'current.json')
    print('열린 회차: ' + (f'{cur["exp"]} / {cur["id"]}' if cur else '없음'))
    if not DATA.exists():
        return 0
    for exp in sorted(p for p in DATA.iterdir() if p.is_dir()):
        rounds = [Round(d) for d in sorted(exp.iterdir()) if (d / 'round.json').exists()]
        if not rounds:
            continue
        print(f'\n{exp.name}')
        for r in sorted(rounds, key=lambda x: x.doc.get('startedAt', '')):
            b = r.doc.get('bottleneck') or {}
            met = {True: '달성', False: '미달'}.get(r.doc.get('goal_met'), '-')
            print(f'  {r.id:<24} {r.doc.get("state", ""):<10} 비교 {r.doc.get("baseline") or "-":<12} 병목 {b.get("stage", "-"):<8} 목표 {met}')
    return 0


# ── AI 도구 ─────────────────────────────────────────────────────────────────────────────
def _archive_for(a: argparse.Namespace) -> tuple[Path, tuple[float, float]]:
    r = current_round(a)
    if getattr(a, 'baseline', False):
        if not r.doc.get('baseline_dir'):
            raise SystemExit('이 회차에는 비교 회차가 없다.')
        r = Round(abspath(r.doc['baseline_dir']))
    return r.path('archive'), ev_mod.round_window(ev_mod.load_json(r.path('key_metrics')))[1]


def cmd_series(a: argparse.Namespace) -> int:
    archive, window = _archive_for(a)
    spec: dict = {'metric': a.metric}
    if a.rate:
        spec['rate'] = True
    if a.by:
        spec['by'] = [b.strip() for b in a.by.split(',') if b.strip()]
    if a.where:
        spec['where'] = dict(w.split('=', 1) for w in a.where)
    if a.combine != 'sum':
        spec['combine'] = a.combine
    if a.per:
        spec['per'] = a.per
        spec['rate'] = True
    if a.scale != 1.0:
        spec['scale'] = a.scale
    try:
        rows = sx.group_stats(archive, spec, window)
    except sx.SeriesError as e:
        print(json.dumps({'error': str(e)}, ensure_ascii=False))
        return 1
    rows.sort(key=lambda row: -(row['max'] or 0))
    out = {'spec': spec, 'baseline': bool(a.baseline), 'groups': len(rows),
           'rows': [{k: row[k] for k in ('key', 'avg', 'max', 'p95', 'min', 'last', 'series', 'n')} for row in rows[:a.top]],
           'cite': {'ref': 'series', 'spec': spec, 'group': '<key>', 'stat': 'avg|max|p95|min|last', 'value': '<값>', 'for': 'bottleneck|verdict|other',
                    **({'baseline': True} if a.baseline else {})}}
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0


def cmd_labels(a: argparse.Namespace) -> int:
    archive, _ = _archive_for(a)
    try:
        print(json.dumps(sx.label_summary(archive, a.metric), ensure_ascii=False, indent=1))
    except sx.SeriesError as e:
        print(json.dumps({'error': str(e)}, ensure_ascii=False))
        return 1
    return 0


def cmd_metrics(a: argparse.Namespace) -> int:
    archive, _ = _archive_for(a)
    idx = read_json(archive / 'series_index.json', {})
    names = sorted(n for n in idx if not a.grep or a.grep.lower() in n.lower())
    print(json.dumps({'count': len(names), 'metrics': {n: idx[n].get('series') for n in names}}, ensure_ascii=False, indent=1))
    return 0


# ── 명령 ────────────────────────────────────────────────────────────────────────────────
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest='cmd', required=True)

    def add(name: str, func, help_text: str) -> argparse.ArgumentParser:
        s = sub.add_parser(name, help=help_text)
        s.add_argument('--round-dir', help='회차 폴더(기본: start 로 연 회차)')
        s.set_defaults(func=func)
        return s

    def collect_args(s: argparse.ArgumentParser) -> None:
        s.add_argument('--run', help='런처 run.json — 이 구간을 Prometheus 에서 새로 수집')
        s.add_argument('--start', help='새로 수집할 구간 시작(ISO 8601 UTC)')
        s.add_argument('--end')
        s.add_argument('--archive', help='이미 있는 보관본 폴더(data/obs-archive/…)')
        s.add_argument('--key-metrics', help='이미 있는 핵심 지표 기록(data/key-metrics/….json)')
        s.add_argument('--label')
        s.add_argument('--env-file', action='append', help='스냅샷에 넣을 env 파일(OHT_* 키만, 비밀 키 제외). 여러 번 가능')

    def run_args(s: argparse.ArgumentParser) -> None:
        s.add_argument('--baseline', help='비교 회차 id · none(기본: 직전 회차)')
        s.add_argument('--tolerance', type=float, default=ev_mod.TOLERANCE_PCT, help='이 %% 안의 변화는 동일')
        s.add_argument('--code-dir', action='append', help='AI 가 원리를 확인할 소스 폴더. 여러 번 가능')
        s.add_argument('--runner', choices=('claude', 'manual'), default='claude')
        s.add_argument('--model', help='claude CLI 모델(기본: CLI 기본값)')
        s.add_argument('--timeout', type=int, default=1800)
        s.add_argument('--attempts', type=int, default=3, help='검증 반려 시 AI 에게 돌려보내는 횟수 포함 최대 시도')

    s = sub.add_parser('start', help='① 계획을 먹여 회차를 연다')
    s.add_argument('--plan', required=True, help='사람이 쓴 실험 계획(자유 형식 .md)')
    s.add_argument('--exp', help='실험 폴더(기본: 계획이 있는 폴더). 보고서가 여기에 게시된다')
    s.add_argument('--round', help='회차 id(기본: 계획 파일 이름에서 "-계획" 을 뗀 것)')
    s.add_argument('--started-at', help='회차 시작 시각을 직접 준다(지난 실험을 순서대로 다시 넣을 때)')
    s.add_argument('--force', action='store_true')
    s.set_defaults(func=cmd_start)
    collect_args(add('collect', cmd_collect, '③ 지표 수집 · 실제 구성 스냅샷'))
    s = add('prepare', cmd_prepare, '④ 증거 묶음 · 판정')
    run_args(s)
    s = add('analyze', cmd_analyze, '④⑤⑥ AI 분석(report.md)')
    run_args(s)
    add('check', cmd_check, '⑤⑥ 보고서의 근거 숫자 대조')
    add('publish', cmd_publish, '검증 통과한 보고서를 실험 폴더에 게시')
    run_args(add('run', cmd_run, 'prepare → analyze → check → publish 를 한 번에'))
    s = add('after-run', cmd_after_run, '런처가 실험 끝에 부른다(열린 회차가 있을 때만 collect + run)')
    collect_args(s)
    run_args(s)
    s = sub.add_parser('status', help='회차 목록')
    s.set_defaults(func=cmd_status)
    s = add('series', cmd_series, 'AI 도구: 지표 하나를 그룹별 통계로')
    s.add_argument('--metric', required=True)
    s.add_argument('--rate', action='store_true', help='누적 카운터 → 초당 증가량')
    s.add_argument('--by', help=f'묶을 라벨(쉼표). 허용: {", ".join(sorted(sx.SAFE_LABELS))}')
    s.add_argument('--where', action='append', help='라벨=정규식(전체 일치). 값 앞에 ! 를 붙이면 제외. 여러 번 가능')
    s.add_argument('--combine', choices=sx.COMBINE, default='sum', help='같은 그룹 · 같은 시각의 계열을 합치는 법')
    s.add_argument('--per', help='분모 지표(둘 다 rate 로 바꿔 나눈다. _sum ÷ _count)')
    s.add_argument('--scale', type=float, default=1.0)
    s.add_argument('--top', type=int, default=30)
    s.add_argument('--baseline', action='store_true', help='비교 회차의 보관본에서')
    s = add('labels', cmd_labels, 'AI 도구: 지표의 라벨')
    s.add_argument('--metric', required=True)
    s.add_argument('--baseline', action='store_true')
    s = add('metrics', cmd_metrics, 'AI 도구: 보관본의 지표 이름')
    s.add_argument('--grep')
    s.add_argument('--baseline', action='store_true')
    return p


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, 'reconfigure'):
            stream.reconfigure(encoding='utf-8', errors='replace')
    a = build_parser().parse_args(argv)
    return a.func(a)


if __name__ == '__main__':
    sys.exit(main())

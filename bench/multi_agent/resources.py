"""Memory gate arithmetic (pure functions) for the staged 3→10→100→…→2,000 expansion.

Rule from the plan: never add agents while the Docker VM is above 70 % of its memory, and hold the
next batch/stage when `fixed + per_agent × next_N` would exceed 70 %.

  fixed      VM usage not attributable to agent containers (generator, shim, daemon, other projects).
             Taken as the larger of the measured baseline (VM used with 0 agents of this namespace) and
             the current `vm_used − Σ agent containers`, so the VM-vs-container gap is included.
  per_agent  the largest of: evidence records from earlier stages (normal and retry runs, each
             = max(container RSS peak, per-agent VM increment)), an operator-declared peak
             (`--per-agent`), and the in-run peaks observed while this start is batching.

Below PILOT_MAX agents the per-agent cost may be unknown (that is what the pilot measures); the
current-usage limit and the disk floor still apply. Above PILOT_MAX a per-agent value is mandatory.
70 % is a conservative test threshold, not an optimum. Unmeasured values are NOT_MEASURED and block.
"""
from __future__ import annotations

import os
import re

# OHT_KIT_MEM_THRESHOLD_PCT(퍼센트, 기본 70). 키트 설정 창 값(memThresholdPct)을 ops814-g-up.ps1 이 넘긴다. 100 이면 사실상 끈 것.
# 실패한 실행의 normal 기록(재시도로 부푼 값)이 최신이 되면 예측이 커져 다음 켜기를 막을 수 있다.
def _threshold_from_env() -> float:
    raw = os.environ.get('OHT_KIT_MEM_THRESHOLD_PCT', '').strip()
    try:
        pct = float(raw) if raw else 70.0
    except ValueError:
        pct = 70.0
    return min(max(pct, 1.0), 100.0) / 100.0


THRESHOLD = _threshold_from_env()
PILOT_MAX = 10
NOT_MEASURED = 'NOT_MEASURED'
EVIDENCE_LABELS = ('baseline', 'normal', 'retry', 'other')
EVIDENCE_RECORD = 'evidence'

_MEMINFO_RE = re.compile(r'^(\w+):\s+(\d+)\s*kB', re.MULTILINE)


def parse_meminfo(text: str) -> dict:
    values = {m.group(1): int(m.group(2)) * 1024 for m in _MEMINFO_RE.finditer(text or '')}
    total = values.get('MemTotal')
    available = values.get('MemAvailable')
    if total is None or available is None:
        return {'total': NOT_MEASURED, 'used': NOT_MEASURED, 'available': NOT_MEASURED}
    return {'total': total, 'available': available, 'used': total - available}


def _int_or_none(v):
    return v if isinstance(v, int) and not isinstance(v, bool) else None


def validate_evidence(record: dict, path: str = '') -> dict:
    if not isinstance(record, dict) or record.get('record') != EVIDENCE_RECORD:
        raise ValueError(f'{path}: not an evidence record (run `measure` to create one)')
    for key in ('label', 'vmTotal', 'vmUsedPeak', 'fixedBaseline', 'runningAgents'):
        if key not in record:
            raise ValueError(f'{path}: evidence lacks {key}')
    if record['label'] != 'baseline' and _int_or_none(record.get('perAgentBytes')) is None:
        raise ValueError(f'{path}: evidence of label {record["label"]} has no perAgentBytes (0 agents measured?)')
    return record


def per_agent_estimate(evidence: list[dict], operator: int | None, inrun: dict | None) -> tuple[int | None, list]:
    """Largest available per-agent cost and where each candidate came from."""
    candidates = []
    for ev in evidence or []:
        v = _int_or_none(ev.get('perAgentBytes'))
        if v is not None:
            candidates.append((v, f'evidence:{ev.get("label")}@{ev.get("runningAgents")}'))
    if _int_or_none(operator) is not None:
        candidates.append((operator, 'operator:--per-agent'))
    for key in ('containerPeak', 'vmIncrementPerAgent'):
        v = _int_or_none((inrun or {}).get(key))
        if v is not None:
            candidates.append((v, f'inrun:{key}'))
    if not candidates:
        return None, []
    best = max(candidates, key=lambda c: c[0])
    return best[0], [{'bytes': b, 'source': s} for b, s in candidates]


def fixed_floor(evidence: list[dict]) -> int | None:
    values = [_int_or_none(ev.get('fixedBaseline')) for ev in evidence or []]
    values = [v for v in values if v is not None]
    return max(values) if values else None


def gate(vm_total, vm_used, container_sum, per_agent, next_total_agents: int, threshold: float = THRESHOLD,
         fixed_floor_bytes: int | None = None) -> dict:
    """Decide whether the next batch (or the next stage N) may start."""
    result = {'threshold': threshold, 'vmTotal': vm_total, 'vmUsed': vm_used, 'containerSum': container_sum,
              'perAgentBytes': per_agent, 'fixedBytes': None, 'currentRatio': None, 'projectedBytes': None,
              'projectedRatio': None, 'nextTotalAgents': next_total_agents, 'allowed': False, 'reason': None}
    if _int_or_none(vm_total) is None or _int_or_none(vm_used) is None or vm_total <= 0:
        result['reason'] = 'VM_NOT_MEASURED'
        return result
    container_sum = _int_or_none(container_sum) or 0
    fixed = max(0, vm_used - container_sum)
    if _int_or_none(fixed_floor_bytes) is not None:
        fixed = max(fixed, fixed_floor_bytes)
    result['fixedBytes'] = fixed
    result['currentRatio'] = round(vm_used / vm_total, 4)
    if result['currentRatio'] > threshold:
        result['reason'] = 'CURRENT_ABOVE_THRESHOLD'
        return result
    if _int_or_none(per_agent) is None:
        if next_total_agents <= PILOT_MAX:
            result['allowed'] = True
            result['reason'] = 'PILOT_NO_PER_AGENT_SAMPLE'
        else:
            result['reason'] = 'PER_AGENT_NOT_MEASURED'
        return result
    projected = fixed + per_agent * next_total_agents
    result['projectedBytes'] = projected
    result['projectedRatio'] = round(projected / vm_total, 4)
    if result['projectedRatio'] > threshold:
        result['reason'] = 'PROJECTED_ABOVE_THRESHOLD'
        return result
    result['allowed'] = True
    result['reason'] = 'OK'
    return result


def evidence_from_samples(label: str, samples: list[dict], interval_sec: float, baseline_fixed: int | None,
                          namespace: str, at: str) -> dict:
    """samples: [{vmTotal, vmUsed, containerSum, containerMax, running}] taken over time while agents run.

    perAgentBytes = max(peak container RSS, (peak VM used − fixed) / running agents). With a baseline
    record the fixed cost is the VM usage measured with no agents; otherwise the smallest observed
    VM−container gap is used and reported as such (less conservative).
    """
    if not samples:
        raise ValueError('no samples')
    running = samples[0]['running']
    if any(s['running'] != running for s in samples):
        raise ValueError('agent count changed during measurement; measure again')
    vm_total = samples[0]['vmTotal']
    vm_used_peak = max(s['vmUsed'] for s in samples)
    container_sum_peak = max(s['containerSum'] for s in samples)
    container_max_peak = max(s['containerMax'] for s in samples)
    gap_min = min(s['vmUsed'] - s['containerSum'] for s in samples)
    if label == 'baseline':
        if running != 0:
            raise ValueError('baseline must be measured with 0 agents of this namespace running')
        fixed = vm_used_peak
        basis = 'baseline:vmUsedPeak'
    elif baseline_fixed is not None:
        fixed = baseline_fixed
        basis = 'baselineRecord'
    else:
        fixed = max(0, gap_min)
        basis = 'minObservedGap(no baseline record; less conservative)'
    per_agent = None
    vm_increment = None
    if running > 0:
        vm_increment = max(0, (vm_used_peak - fixed)) // running
        per_agent = max(container_max_peak, vm_increment)
    return {'record': EVIDENCE_RECORD, 'schemaVersion': 1, 'namespace': namespace, 'label': label, 'at': at,
            'samples': len(samples), 'intervalSec': interval_sec, 'runningAgents': running, 'vmTotal': vm_total,
            'vmUsedPeak': vm_used_peak, 'containerSumPeak': container_sum_peak, 'containerMaxPeak': container_max_peak,
            'fixedBaseline': fixed, 'fixedBasis': basis, 'vmIncrementPerAgent': vm_increment,
            'perAgentBytes': per_agent, 'threshold': THRESHOLD,
            'note': 'docker stats are point samples; take enough samples over the normal and the retry phase'}


def limit_sum(limit_bytes: int, agents: int, vm_total) -> dict:
    """Sum of configured mem_limits. Informational: a limit is not a reservation and not a prediction."""
    total = limit_bytes * agents
    ratio = round(total / vm_total, 4) if _int_or_none(vm_total) and vm_total > 0 else NOT_MEASURED
    return {'agents': agents, 'limitBytes': limit_bytes, 'limitSumBytes': total, 'limitSumRatio': ratio}

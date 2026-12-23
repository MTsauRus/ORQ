"""Minimal deterministic YAML writer for the Compose files this tool generates.

The standard library has no YAML module. We only need mappings, sequences, strings, integers,
booleans and null. Every string is written double-quoted using JSON escaping, which is valid
YAML and avoids accidental type coercion (e.g. `restart: no`, port strings, hex-like IDs).
"""
from __future__ import annotations

import json
import re

_PLAIN_KEY = re.compile(r'^[A-Za-z_][A-Za-z0-9_.-]*$')


def dumps(value) -> str:
    lines: list[str] = []
    _emit(value, 0, lines)
    return '\n'.join(lines) + '\n'


def _scalar(v) -> str:
    if v is True:
        return 'true'
    if v is False:
        return 'false'
    if v is None:
        return 'null'
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, str):
        return json.dumps(v, ensure_ascii=False)
    raise TypeError(f'unsupported YAML scalar: {type(v).__name__}')


def _inline(v) -> str:
    if isinstance(v, dict) and not v:
        return '{}'
    if isinstance(v, list) and not v:
        return '[]'
    return _scalar(v)


def _emit(v, depth: int, lines: list[str]) -> None:
    pad = '  ' * depth
    if isinstance(v, dict):
        if not v:
            lines.append(pad + '{}')
            return
        for key, val in v.items():
            if not isinstance(key, str):
                raise TypeError('YAML keys must be strings')
            k = key if _PLAIN_KEY.match(key) else json.dumps(key, ensure_ascii=False)
            if isinstance(val, (dict, list)) and val:
                lines.append(f'{pad}{k}:')
                _emit(val, depth + 1, lines)
            else:
                lines.append(f'{pad}{k}: {_inline(val)}')
    elif isinstance(v, list):
        if not v:
            lines.append(pad + '[]')
            return
        for item in v:
            if isinstance(item, (dict, list)) and item:
                sub: list[str] = []
                _emit(item, depth + 1, sub)
                lines.append(f'{pad}- {sub[0].lstrip()}')
                lines.extend(sub[1:])
            else:
                lines.append(f'{pad}- {_inline(item)}')
    else:
        lines.append(pad + _scalar(v))

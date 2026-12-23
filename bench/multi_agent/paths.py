"""Confidential-data placement: run folders, source manifests and verify outputs stay under a `data/` folder."""
from __future__ import annotations

from pathlib import Path

from .errors import ToolError


def resolve_strictish(path) -> Path:
    """Resolve symlinks/junctions of the existing part of the path (Windows junctions included)."""
    return Path(path).resolve()


def under_data(path) -> bool:
    p = resolve_strictish(path)
    return any(part.lower() == 'data' for part in p.parts[:-1]) or p.name.lower() == 'data'


def require_under_data(path, what: str) -> Path:
    p = resolve_strictish(path)
    if not under_data(p):
        raise ToolError('PATH_OUTSIDE_DATA', f'{what} must be under a data/ folder (confidential outputs never leave '
                        f'data/): {p.as_posix()}', path=p.as_posix())
    return p


def is_within(path: Path, root: Path) -> bool:
    try:
        resolve_strictish(path).relative_to(resolve_strictish(root))
        return True
    except ValueError:
        return False

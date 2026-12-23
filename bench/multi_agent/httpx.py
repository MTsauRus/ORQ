"""Small urllib helper shared by preflight, runner client and ClickHouse queries (no third-party deps)."""
from __future__ import annotations

import json
import socket
import urllib.error
import urllib.request

from .errors import ToolError


def request(method: str, url: str, body: bytes | None = None, headers: dict | None = None,
            timeout: float = 10) -> dict:
    """Returns {'status': int|None, 'body': bytes, 'error': str|None}. Never raises for HTTP status."""
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return {'status': r.status, 'body': r.read(), 'error': None, 'headers': dict(r.headers)}
    except urllib.error.HTTPError as e:
        return {'status': e.code, 'body': e.read(), 'error': None, 'headers': dict(e.headers)}
    except (urllib.error.URLError, socket.timeout, ConnectionError, OSError) as e:
        return {'status': None, 'body': b'', 'error': str(getattr(e, 'reason', e)), 'headers': {}}


def stream_lines(method: str, url: str, body: bytes | None = None, headers: dict | None = None,
                 timeout: float = 120, code: str = 'HTTP_FAILED'):
    """Yield decoded response lines without buffering the whole body (bounded memory for big results)."""
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            for raw in r:
                line = raw.decode('utf-8').rstrip('\r\n')
                if line:
                    yield line
    except urllib.error.HTTPError as e:
        raise ToolError(code, f'HTTP {e.code}: {e.read()[:300].decode("utf-8", "replace")}') from None
    except (urllib.error.URLError, socket.timeout, ConnectionError, OSError) as e:
        raise ToolError(code, f'connection failed: {getattr(e, "reason", e)}') from None


def json_body(resp: dict):
    try:
        return json.loads(resp['body'].decode('utf-8'))
    except (ValueError, UnicodeDecodeError):
        return None

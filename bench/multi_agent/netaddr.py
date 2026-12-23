"""Target address rules: an explicit IPv4 address of a real NIC on the test network.

Rejected in every mode: loopback, unspecified, multicast, broadcast, link-local, reserved,
`localhost`, service DNS names and anything that is not an IPv4 literal. RFC 1918 addresses are
accepted as-is. Other addresses (campus/company LANs often use public-looking ranges such as
70.12.0.0/16) are accepted only when the operator confirms in the config that the address belongs
to the isolated test network (`targetNetworkConfirmed`), so the tool never silently targets an
arbitrary Internet host. `host.docker.internal` is accepted only in the explicit `local` mode,
which exists for a single-PC functional check and is never promoted to a two-PC result.
"""
from __future__ import annotations

import ipaddress

from .errors import ToolError

LOCAL_ONLY_NAMES = ('host.docker.internal',)
BROADCAST = ipaddress.IPv4Address('255.255.255.255')


def validate_target(host: str, mode: str = 'lan', confirmed: str | None = None, what: str = 'targetHost') -> str:
    if mode not in ('lan', 'local'):
        raise ToolError('INVALID_CONFIG', f'targetMode must be lan or local, got {mode!r}')
    if not isinstance(host, str) or not host.strip():
        raise ToolError('INVALID_TARGET', f'{what} must be a non-empty string')
    host = host.strip()
    if host.lower() in LOCAL_ONLY_NAMES:
        if mode == 'local':
            return host.lower()
        raise ToolError('INVALID_TARGET', f'{host} is only allowed with targetMode=local', host=host)
    try:
        addr = ipaddress.IPv4Address(host)
    except ValueError:
        raise ToolError('INVALID_TARGET',
                        f'{what} must be an IPv4 literal (no localhost, DNS or service names)', host=host) from None
    reasons = []
    if addr.is_loopback:
        reasons.append('loopback')
    if addr.is_unspecified:
        reasons.append('unspecified')
    if addr.is_multicast:
        reasons.append('multicast')
    if addr == BROADCAST:
        reasons.append('broadcast')
    if addr.is_link_local:
        reasons.append('link-local')
    if addr.is_reserved:
        reasons.append('reserved')
    if reasons:
        raise ToolError('INVALID_TARGET', f'{host} is {", ".join(reasons)}; use the NIC address of the other PC',
                        host=host)
    if not addr.is_private and not (isinstance(confirmed, str) and confirmed.strip()):
        raise ToolError('INVALID_TARGET',
                        f'{host} is outside RFC 1918; set targetNetworkConfirmed to a short note confirming it is '
                        'the NIC address on the isolated test network (e.g. "wifi 70.12/16 test lab, operator KSR")',
                        host=host)
    return str(addr)


def validate_port(port, name: str = 'port') -> int:
    if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
        raise ToolError('INVALID_CONFIG', f'{name} must be an integer 1..65535')
    return port

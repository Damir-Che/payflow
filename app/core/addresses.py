from __future__ import annotations

import ipaddress


def is_internal_ip(address: str) -> bool:
    """Всё, что не публичный unicast. ValueError, если это не IP."""
    ip = ipaddress.ip_address(address)
    if isinstance(ip, ipaddress.IPv6Address) and ip.is_site_local:
        return True
    # is_reserved: IPv4 внутри IPv6 (::ffff:0:0/96, 64:ff9b::/96), is_global такие адреса пропускает
    return not ip.is_global or ip.is_multicast or ip.is_reserved

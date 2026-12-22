"""The read-only rule for every platform's read client (SPEC B4, Z3.2).

A read client sends GET. Some platforms read through POST (for example a run query). Such a platform's read client may
send POST only to the read-only endpoints named in its own fixed list, given here as full-match path patterns, each
covered by a test. Every other method, and POST to any other path, is refused before the request leaves the client.
The list is fixed in code: nothing at run time (a setting, a request, a model's output) can add to it.
"""

import re
from collections.abc import Callable, Iterable
from typing import Any


class ReadOnlyRequestRefused(RuntimeError):
    """A request a read client may not send: not GET, and not a POST to a listed read-only endpoint."""


def read_only_guard(read_only_posts: Iterable[str] = ()) -> Callable[[Any], None]:
    """A request hook for a read client (an httpx request: anything with ``method`` and ``url.path``; this module
    speaks no HTTP itself, SPEC B2). ``read_only_posts``: full-match regular expressions of the paths a
    POST may go to. Empty (the default): GET only."""
    patterns = tuple(re.compile(p) for p in read_only_posts)
    for pattern in patterns:
        if any(pattern.fullmatch(probe) for probe in ("", "/", "/not-a-platform-endpoint/x")):
            raise ValueError(f"read-only POST pattern {pattern.pattern!r} matches everything")

    def enforce(request: Any) -> None:
        if request.method == "GET":
            return
        path = request.url.path
        if request.method == "POST" and any(p.fullmatch(path) for p in patterns):
            return
        raise ReadOnlyRequestRefused(f"read client refused {request.method} {path}")

    return enforce

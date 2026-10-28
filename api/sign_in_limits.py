"""The server-wide limit on failed sign-ins (SPEC Part M, FAILED_SIGN_INS_PER_MINUTE).

It counts failed sign-ins only, from every client together, over a sliding minute on the server's clock. While the
count is at the limit every sign-in is refused (429). It reads no address and no header, so no forwarded value can
change it. Counted in API process memory: fresh on a restart, kept per process.

A brake on guessing at scale, not a protection for availability: anyone sending enough wrong passwords can block
everyone's sign-ins for a minute.
"""

import threading
from collections import deque
from collections.abc import Callable
from datetime import datetime, timedelta

WINDOW = timedelta(minutes=1)


class FailedSignInLimit:
    def __init__(self, limit: int, clock: Callable[[], datetime]) -> None:
        self._limit, self._clock = limit, clock
        self._failures: deque[datetime] = deque()
        self._lock = threading.Lock()

    def _prune(self, now: datetime) -> None:
        while self._failures and now - self._failures[0] >= WINDOW:
            self._failures.popleft()

    def refusing(self) -> bool:
        with self._lock:
            self._prune(self._clock())
            return len(self._failures) >= self._limit

    def record_failure(self) -> int | None:
        """Count one failed sign-in. Returns the count when this failure reached the limit (it has just tripped),
        else None."""
        with self._lock:
            now = self._clock()
            self._prune(now)
            self._failures.append(now)
            return len(self._failures) if len(self._failures) == self._limit else None

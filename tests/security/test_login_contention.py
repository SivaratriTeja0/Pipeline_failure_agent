"""A-10: password sign-in never holds the API's global lock (approvals and executions are not stalled by
sign-in attempts), parallel wrong guesses are all counted towards the lockout, and each client is rate-limited."""

import threading
import time

from core.models.enums import PrincipalType, Role
from security.auth import InMemoryCredentialStore, InMemoryPrincipalStore, LoginError, PasswordLogin, create_principal
from tests.api_helpers import build_api

PASSWORD = "correct horse battery staple"


def test_login_does_not_wait_for_the_global_lock():
    api = build_api()
    api.container.login.set_password("alice", PASSWORD)
    held, release = threading.Event(), threading.Event()

    def hold_lock():  # e.g. an execution that is verifying for minutes
        with api.container.lock:
            held.set()
            release.wait(30)

    holder = threading.Thread(target=hold_lock)
    holder.start()
    held.wait(5)
    try:
        started = time.monotonic()
        response = api.client.post("/auth/login", json={"principal_id": "alice", "password": PASSWORD})
        elapsed = time.monotonic() - started
    finally:
        release.set()
        holder.join(10)
    assert response.status_code == 200 and elapsed < 10


def test_parallel_wrong_guesses_are_all_counted():
    principals, credentials = InMemoryPrincipalStore(), InMemoryCredentialStore()
    create_principal(principals, "alice", PrincipalType.HUMAN, frozenset({Role.APPROVER}))
    login = PasswordLogin(principals, credentials, max_failures=5)
    login.set_password("alice", PASSWORD)
    barrier = threading.Barrier(5)

    def guess():
        barrier.wait()
        try:
            login.login("alice", "wrong wrong wrong")
        except LoginError:
            pass

    threads = [threading.Thread(target=guess) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    # Five wrong guesses, however interleaved, lock the account: even the right password is refused now.
    try:
        login.login("alice", PASSWORD)
        locked = False
    except LoginError as exc:
        locked = exc.locked
    assert locked


def test_each_client_is_rate_limited():
    api = build_api(env={"LOGIN_ATTEMPTS_PER_MINUTE": "3"})
    api.container.login.set_password("alice", PASSWORD)
    statuses = [api.client.post("/auth/login", json={"principal_id": "mallory", "password": "x"}).status_code
                for _ in range(4)]
    assert statuses == [401, 401, 401, 429]
    limited = api.client.post("/auth/login", json={"principal_id": "alice", "password": PASSWORD})
    assert limited.status_code == 429 and "this client" in limited.json()["detail"]

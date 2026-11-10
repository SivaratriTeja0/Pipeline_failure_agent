"""The read-credential check's 401 on Airflow 3 (REST API v2) with a username and password, from Stage 1 on the owner's
own Airflow 3.3.2 (2026-11-09): Airflow 3 accepts only a token on its REST API, so a correct username and password
get 401, and the old reason ("check the username and password, or the token") sent the person looking for a typo.

Fixed reasons only (api/read_check.py): the check is told only whether the credentials are a username and password,
never their values, and nothing from Airflow is echoed."""

import httpx

from api.read_check import REASONS, REFUSED, run_read_check

V2_PASSWORD = ("Airflow 3 accepts only a token on its REST API, so a username and password get 401: get a token from "
               "Airflow's /auth/token with this account and connect with Token")


def airflow3_refusing_the_dag_list() -> httpx.Client:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v2/version":
            return httpx.Response(200, json={"version": "3.3.2", "git_version": None})
        if path == "/api/v2/monitor/health":
            return httpx.Response(200, json={"metadatabase": {"status": "healthy"},
                                             "scheduler": {"status": "healthy"}})
        return httpx.Response(401, json={"detail": "Not authenticated"})
    return httpx.Client(base_url="http://airflow.test", transport=httpx.MockTransport(handler))


def check(api_version: str, password_auth: bool) -> dict:
    clock = iter(range(1000))
    return run_read_check(airflow3_refusing_the_dag_list(), "http://airflow.test", api_version, request_timeout=5,
                          deadline=12, monotonic=lambda: float(next(clock)), set_timeouts=False,
                          password_auth=password_auth)


def test_a_username_and_password_on_airflow_3_says_a_token_is_needed():
    result = check("v2", password_auth=True)
    assert result["status"] == "refused" and result["reason"] == "rejected_v2_password"
    assert result["detail"] == V2_PASSWORD == REASONS["rejected_v2_password"]
    assert "rejected_v2_password" in REFUSED  # refused: nothing is saved


def test_a_token_refused_on_airflow_3_keeps_the_general_reason():
    result = check("v2", password_auth=False)
    assert result["reason"] == "rejected" and "token" in result["detail"]


def test_airflow_2_keeps_the_general_reason():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"detail": "Unauthorized"})
    clock = iter(range(1000))
    result = run_read_check(httpx.Client(base_url="http://airflow.test", transport=httpx.MockTransport(handler)),
                            "http://airflow.test", "v1", request_timeout=5, deadline=12,
                            monotonic=lambda: float(next(clock)), set_timeouts=False, password_auth=True)
    assert result["reason"] == "rejected"

"""Connect a platform's DAG list is paged and cached (new-user improvements).

- GET /airflow-connections/{id}/dags?limit=&offset= returns one page (limit 1-50, default 20) with the total, the
  number of DAG ids skipped because they fail the id pattern, and whether the list stopped at the cap (1,000 DAGs).
  Nothing past the first 100 is dropped silently any more.
- The DAG list is read from Airflow page by page and cached per connection and credential version for 60 s (server
  clock); tasks are read only for the DAGs on the page asked for, and cached the same way. refresh=true reads again.
- Importing a pipeline reads that one DAG and its tasks, never the whole list.
All GET, through the read client.
"""

import re

import httpx
import pytest

from tests.integration.test_guided_fix import GUIDED_READER, guided_api

ANSWERS = {"writes": "upsert", "repeat_safe": "yes", "state": "none", "overlap": "not_allowed"}


def airflow_with(n_dags: int, bad_ids: int = 0):
    """An Airflow 2 with n_dags valid DAGs (dag_000 ...) and bad_ids ids that fail the pattern; logs each request."""
    ids = [f"dag_{i:04d}" for i in range(n_dags)] + [f"bad id {i}!" for i in range(bad_ids)]
    seen: list[httpx.Request] = []

    def handler(request):
        seen.append(request)
        p = request.url.path
        if p == "/api/v1/dags":
            limit, offset = int(request.url.params["limit"]), int(request.url.params["offset"])
            page = [{"dag_id": d, "is_paused": False} for d in ids[offset: offset + limit]]
            return httpx.Response(200, json={"dags": page, "total_entries": len(ids)})
        m = re.fullmatch(r"/api/v1/dags/([^/]+)/tasks", p)
        if m:
            return httpx.Response(200, json={"tasks": [{"task_id": "extract"}, {"task_id": "load"}],
                                             "total_entries": 2})
        m = re.fullmatch(r"/api/v1/dags/([^/]+)", p)
        if m:
            return httpx.Response(200, json={"dag_id": m.group(1), "is_paused": False})
        return httpx.Response(404, json={})
    return seen, handler


def reading(api, handler):
    original = api.container.connections._http

    def http(base_url, creds, *, write):
        if write:
            return original(base_url, creds, write=write)
        return httpx.Client(base_url=base_url, transport=httpx.MockTransport(handler), timeout=60)
    api.container.connections._http = http
    api.container.connections._runtimes.clear()
    api.container.connections._dag_cache.clear()  # guided_api listed the built-in fake's DAGs; this is another Airflow


def page(api, cid, **params):
    return api.get(f"/airflow-connections/{cid}/dags", params=params)


def list_reads(seen):
    return [r for r in seen if r.url.path == "/api/v1/dags"]


def task_reads(seen):
    return [r for r in seen if r.url.path.endswith("/tasks")]


def test_a_page_has_the_total_and_the_skipped_ids_and_nothing_past_100_is_dropped():
    api, cid = guided_api(live=False)
    seen, handler = airflow_with(247, bad_ids=3)
    reading(api, handler)
    first = page(api, cid, limit=20)
    assert first.status_code == 200, first.text
    body = first.json()
    assert [d["pipeline_id"] for d in body["dags"]] == [f"dag_{i:04d}" for i in range(20)]
    assert body["total"] == 247 and body["skipped"] == 3 and body["truncated"] is False
    assert body["limit"] == 20 and body["offset"] == 0
    assert body["dags"][0]["task_ids"] == ["extract", "load"]
    last = page(api, cid, limit=20, offset=240).json()
    assert [d["pipeline_id"] for d in last["dags"]] == [f"dag_{i:04d}" for i in range(240, 247)]
    assert {r.method for r in seen} == {"GET"}


def test_tasks_are_read_only_for_the_page_and_the_list_is_read_in_pages_of_100():
    api, cid = guided_api(live=False)
    seen, handler = airflow_with(247)
    reading(api, handler)
    assert page(api, cid, limit=10).status_code == 200
    assert len(task_reads(seen)) == 10
    assert len(list_reads(seen)) == 3  # 100 + 100 + 47


def test_the_list_and_tasks_are_cached_for_60_seconds_and_refresh_reads_again():
    api, cid = guided_api(live=False)
    seen, handler = airflow_with(30)
    reading(api, handler)
    page(api, cid, limit=10)
    before_lists, before_tasks = len(list_reads(seen)), len(task_reads(seen))
    page(api, cid, limit=10)  # same page, within 60 s: nothing read again
    assert (len(list_reads(seen)), len(task_reads(seen))) == (before_lists, before_tasks)
    api.clock.advance(59)
    page(api, cid, limit=10)
    assert len(list_reads(seen)) == before_lists
    api.clock.advance(1)  # 60 s after the read: expired
    page(api, cid, limit=10)
    assert len(list_reads(seen)) == before_lists + 1
    now = len(list_reads(seen))
    page(api, cid, limit=10, refresh="true")
    assert len(list_reads(seen)) == now + 1


def test_new_read_credentials_do_not_use_the_old_cache():
    api, cid = guided_api(live=False)
    seen, handler = airflow_with(30)
    reading(api, handler)
    page(api, cid, limit=10)
    lists = len(list_reads(seen))
    replaced = api.client.put(f"/airflow-connections/{cid}/read-credentials", headers=api.h("human-engineer"),
                              json={"username": "ravi-reader-3", "token": None,  # fake test data
                                    "password": GUIDED_READER["password"] + "-rotated"})
    assert replaced.status_code == 200, replaced.text
    page(api, cid, limit=10)
    assert len(list_reads(seen)) == lists + 1  # a new credential version: read again with the new account


def test_the_list_stops_at_1000_dags_and_says_so():
    api, cid = guided_api(live=False)
    seen, handler = airflow_with(1500)
    reading(api, handler)
    body = page(api, cid, limit=5).json()
    assert body["total"] == 1000 and body["truncated"] is True
    assert len(list_reads(seen)) == 10


@pytest.mark.parametrize("params", [{"limit": 0}, {"limit": 51}, {"offset": -1}])
def test_the_page_size_is_bounded(params):
    api, cid = guided_api(live=False)
    assert page(api, cid, **params).status_code == 422


def test_registered_flags_are_kept():
    api, cid = guided_api(live=False)  # sales_etl is imported from this connection
    body = page(api, cid, limit=50).json()
    sales = next(d for d in body["dags"] if d["pipeline_id"] == "sales_etl")
    assert sales["registered"] is True and sales["registered_elsewhere"] is False


def test_importing_reads_only_that_dag_never_the_whole_list():
    api, cid = guided_api(live=False)
    seen, handler = airflow_with(247)
    reading(api, handler)
    imported = api.post(f"/airflow-connections/{cid}/pipelines", who="human-engineer",
                        json={"pipeline_id": "dag_0123", "answers": {"extract": ANSWERS, "load": ANSWERS}})
    assert imported.status_code == 201, imported.text
    assert list_reads(seen) == []
    assert sorted(r.url.path for r in seen) == ["/api/v1/dags/dag_0123", "/api/v1/dags/dag_0123/tasks"]


def test_importing_a_dag_that_is_not_visible_is_404():
    api, cid = guided_api(live=False)
    _, handler = airflow_with(5)

    def missing(request):
        if request.url.path.startswith("/api/v1/dags/nope"):
            return httpx.Response(404, json={})
        return handler(request)
    reading(api, missing)
    refused = api.post(f"/airflow-connections/{cid}/pipelines", who="human-engineer",
                       json={"pipeline_id": "nope", "answers": {"x": ANSWERS}})
    assert refused.status_code == 404 and "not visible" in refused.text

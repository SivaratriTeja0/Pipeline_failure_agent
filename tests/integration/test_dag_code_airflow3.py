"""I24 (SPEC Part H) on API v2 (Airflow 3) and the read client's DAG-source GET on both versions.

Airflow 3 prints no source line in its structured traceback and serves the source it stored per DAG version. The agent
reads the version recorded on the failed task instance; without it there is no excerpt (no fallback to the latest).
Responses here are authored in the shape the recorded 3.3.2 fixtures show (task instance ``dag_version``, structured
``error_detail``); the DAG-source response shape is confirmed on a live Airflow before commit.
"""

import json

import httpx
import pytest

from adapters.airflow.adapter import AirflowAdapter
from adapters.airflow.client import AirflowReadClient, AirflowReadConfig, AirflowResponseError
from core.evidence.dag_code import DAG_CODE, DagCodeInfo, DagCodeStatus, LineMatch
from core.models.enums import ContentKind
from core.models.reads import ReadRequest
from demo.fake_airflow.dag_sources import default_source

DAG, RUN, FILE = "sales_etl", "scheduled__2026-10-08T00:00:00+00:00", "/opt/airflow/dags/sales_etl.py"
FRAMES = [{"filename": "/home/airflow/.local/lib/python3.13/site-packages/airflow/sdk/execution_time/task_runner.py",
           "lineno": 1579, "name": "_run_task_and_map_outcome"},
          {"filename": FILE, "lineno": 42, "name": "load"},
          {"filename": "/home/airflow/.local/lib/python3.13/site-packages/psycopg2/extensions.py", "lineno": 91,
           "name": "execute"}]


def v2_log() -> dict:
    return {"content": [
        {"timestamp": "2026-10-09T00:04:09Z", "level": "error", "event": "Task failed with exception",
         "error_detail": [{"exc_type": "OperationalError", "exc_value": "Connection reset by peer", "frames": FRAMES,
                           "exceptions": []}]}]}


class Airflow3:
    """Answers the few GETs the adapter makes, and records every request."""

    def __init__(self, *, version: int | None = 4, source: str | None = None) -> None:
        self.version, self.source, self.requests = version, source or default_source(DAG), []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        if path.endswith("/taskInstances"):
            ti = {"task_id": "load", "dag_id": DAG, "dag_run_id": RUN, "state": "failed", "try_number": 1,
                  "map_index": -1, "end_date": "2026-10-09T00:04:10Z",
                  "dag_version": None if self.version is None else {"version_number": self.version}}
            return httpx.Response(200, json={"task_instances": [ti], "total_entries": 1})
        if "/logs/" in path:
            return httpx.Response(200, json=v2_log())
        if path.endswith(f"/dags/{DAG}/details"):
            return httpx.Response(200, json={"dag_id": DAG, "fileloc": FILE, "last_parsed_time": "2026-10-09T00:00:30Z"})
        if path == f"/api/v2/dagSources/{DAG}":
            return httpx.Response(200, json={"content": self.source, "dag_id": DAG,
                                             "version_number": int(request.url.params["version_number"])})
        return httpx.Response(404, json={"detail": "not found"})


def adapter(fake: Airflow3) -> AirflowAdapter:
    http = httpx.Client(base_url="http://airflow.local", transport=httpx.MockTransport(fake))
    return AirflowAdapter(AirflowReadClient(AirflowReadConfig(base_url="http://airflow.local", api_version="v2"),
                                            http=http))


REQ = ReadRequest(pipeline_id=DAG, execution_id=RUN, task_id="load", attempt_number=1, include_dag_code=True)


def code_item(result):
    (item,) = [e for e in result.evidence if e.content_kind is ContentKind.DAG_CODE_EXCERPT]
    return item, DagCodeInfo.model_validate(item.metadata[DAG_CODE])


def test_I24_airflow_3_reads_the_source_stored_for_the_task_instances_dag_version():
    fake = Airflow3(version=4)
    item, info = code_item(adapter(fake).get_run_output(REQ))
    assert info.status is DagCodeStatus.EXCERPT and info.match is LineMatch.STORED_VERSION and info.line == 42
    assert "differ" not in info.label
    assert info.label.startswith("source stored for DAG version 4; Airflow can replace it when the file changes without a new version, so it may not be the code that failed") and "matches" not in info.label
    # Airflow can replace the stored source without a new version: never used for confidence (SPEC Part H)
    assert item.temporal_label.value == "MISMATCHED"
    assert "shows where the DAG file called execute in extensions.py" in info.label
    assert "cursor.execute(MERGE_SQL)" in item.value
    sources = [r for r in fake.requests if "/dagSources/" in r.url.path]
    assert len(sources) == 1 and sources[0].url.params["version_number"] == "4"
    assert sum(r.url.path.endswith("/details") for r in fake.requests) == 1
    assert {r.method for r in fake.requests} == {"GET"}


def test_I24_airflow_3_without_a_recorded_version_gives_no_excerpt_and_no_file_read():
    fake = Airflow3(version=None)
    item, info = code_item(adapter(fake).get_run_output(REQ))
    assert info.status is DagCodeStatus.UNAVAILABLE and item.value is None
    assert not [r for r in fake.requests if "/dagSources/" in r.url.path]  # no fallback to the latest


# ---------------------------------------------------------------- the client's GET, both versions


def client(api_version: str, handler) -> AirflowReadClient:
    http = httpx.Client(base_url="http://airflow.local", transport=httpx.MockTransport(handler))
    return AirflowReadClient(AirflowReadConfig(base_url="http://airflow.local", api_version=api_version), http=http)


def test_I24_v1_reads_by_file_token_and_v2_by_version():
    seen = []

    def handler(request):
        seen.append((request.method, request.url.path, dict(request.url.params)))
        return httpx.Response(200, json={"content": "x = 1\n"})

    assert client("v1", handler).get_dag_source(DAG, file_token="Ii9vcHQvYWlyZmxvdy9kYWdzL3gucHki.sig") == b"x = 1\n"
    assert client("v2", handler).get_dag_source(DAG, version_number=7) == b"x = 1\n"
    assert seen == [("GET", "/api/v1/dagSources/Ii9vcHQvYWlyZmxvdy9kYWdzL3gucHki.sig", {}),
                    ("GET", f"/api/v2/dagSources/{DAG}", {"version_number": "7"})]


@pytest.mark.parametrize("api_version, kwargs", [
    ("v1", {"file_token": None}), ("v1", {"file_token": "../../etc/passwd"}), ("v1", {"file_token": "a/b"}),
    ("v2", {"version_number": None}), ("v2", {"version_number": 0}), ("v2", {"version_number": True}),
], ids=["no-token", "token-traversal", "token-slash", "no-version", "version-zero", "version-bool"])
def test_I24_bad_file_tokens_and_versions_are_refused_before_any_request(api_version, kwargs):
    sent = []
    with pytest.raises(ValueError):
        client(api_version, lambda r: sent.append(r) or httpx.Response(200)).get_dag_source(DAG, **kwargs)
    assert not sent


@pytest.mark.parametrize("body", [b"\xff\xfe not utf-8", b"[]", json.dumps({"content": 5}).encode(),
                                  b'{"content": "\\ud800"}', b'{"content": "' + b"a" * (2 * 1024 * 1024) + b'"}'],
                         ids=["not-utf8", "not-an-object", "content-not-text", "lone-surrogate", "oversize"])
def test_I24_a_source_response_that_is_not_strict_utf8_json_with_content_is_refused(body):
    with pytest.raises(AirflowResponseError):
        client("v2", lambda r: httpx.Response(200, content=body)).get_dag_source(DAG, version_number=1)

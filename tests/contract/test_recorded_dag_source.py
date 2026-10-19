"""Contract tests (SPEC Part J, Part H) against DAG-source responses RECORDED from live Airflow 2.10.5 (API v1) and
3.3.2 (API v2) on 2026-10-19: the read client is replayed against exactly the request it made and must parse exactly
what Airflow returned. The v1 file token, signed with the instance secret, is replaced by a placeholder."""

import ast
import json
from pathlib import Path

import httpx
import pytest

from adapters.airflow.client import AirflowReadClient, AirflowReadConfig
from adapters.airflow.schemas import AirflowDagDetail, AirflowTaskInstance

RECORDED = Path(__file__).parent / "fixtures" / "dag_source_recorded"
VERSIONS = pytest.mark.parametrize("version", ["2.10.5", "3.3.2"])
FAILING_LINE = 'raise RuntimeError("[triage-live] the failing line is in the DAG file itself")'


def manifest(version: str) -> dict:
    return json.loads((RECORDED / version / "manifest.json").read_text(encoding="utf-8"))


def body(version: str, name: str) -> dict:
    return json.loads((RECORDED / version / name).read_text(encoding="utf-8"))


@VERSIONS
def test_manifest_says_recorded_from_a_live_airflow(version):
    m = manifest(version)
    assert m["provenance"].startswith(f"RECORDED FROM A LIVE AIRFLOW {version}")
    assert m["api_version"] == ("v2" if version.startswith("3.") else "v1")
    assert set(m["files"]) == {p.name for p in (RECORDED / version).iterdir() if p.name != "manifest.json"}


@VERSIONS
def test_dag_details_carry_the_file_location_token_and_last_parsed_time(version):
    details = AirflowDagDetail.model_validate(body(version, "dag_details.json"))
    assert details.fileloc == "/opt/airflow/dags/zz_dagcode_own.py"
    assert details.file_token and details.last_parsed_time is not None


@VERSIONS
def test_the_task_instance_records_its_dag_version_only_on_airflow_3(version):
    ti = AirflowTaskInstance.model_validate(body(version, "task_instance.json"))
    if version.startswith("3."):
        assert ti.dag_version is not None and ti.dag_version.version_number == 1
    else:
        assert ti.dag_version is None


@VERSIONS
def test_the_read_client_replays_the_recorded_dag_source_request(version):
    m = manifest(version)
    expected = m["files"]["dag_source.json"]
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        assert request.url.path == expected["path"] and request.url.query.decode() == expected["query"]
        return httpx.Response(200, json=body(version, "dag_source.json"))

    http = httpx.Client(base_url="http://airflow.local", transport=httpx.MockTransport(handler))
    client = AirflowReadClient(AirflowReadConfig(base_url="http://airflow.local", api_version=m["api_version"]),
                               http=http)
    details = AirflowDagDetail.model_validate(body(version, "dag_details.json"))
    ti = AirflowTaskInstance.model_validate(body(version, "task_instance.json"))
    raw = client.get_dag_source(m["dag_id"], file_token=details.file_token,
                                version_number=ti.dag_version.version_number if ti.dag_version else None)
    text = raw.decode("utf-8")
    ast.parse(text)  # text only: parsed, never run
    assert FAILING_LINE in text
    assert [r.method for r in seen] == ["GET"]

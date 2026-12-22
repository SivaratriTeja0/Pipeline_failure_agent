"""The Delete card on Connect a platform (SPEC Part X, DELETE /airflow-connections/{id}): what the UI says will happen,
the typed-name confirmation, and the in-flight refusal. Presentation only: the API decides and enforces everything."""

import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "frontend"))
import connection_delete as cd  # noqa: E402

PIPELINES = [{"pipeline_id": "sales_etl", "connection_id": "conn-aaaaaaaaaaaa"},
             {"pipeline_id": "orders_etl", "connection_id": "conn-aaaaaaaaaaaa"},
             {"pipeline_id": "other_etl", "connection_id": "conn-bbbbbbbbbbbb"},
             {"pipeline_id": "manual_upload", "connection_id": None}]


def incident(iid: str, pipeline: str, state: str) -> dict:
    return {"incident_id": iid, "pipeline_id": pipeline, "state": state}


def test_preview_counts_only_this_connections_pipelines_and_incidents():
    incidents = [incident("inc-1", "sales_etl", "AWAITING_APPROVAL"), incident("inc-2", "orders_etl", "APPROVED"),
                 incident("inc-3", "sales_etl", "RESOLVED"), incident("inc-4", "other_etl", "AWAITING_APPROVAL"),
                 incident("inc-5", "orders_etl", "PLAN_PROPOSED")]
    p = cd.preview("conn-aaaaaaaaaaaa", PIPELINES, incidents)
    assert p.pipelines == ["orders_etl", "sales_etl"]
    assert p.waiting == ["inc-1", "inc-2", "inc-5"] and p.in_flight == []
    assert cd.in_flight_reason(p) is None


def test_consequences_say_everything_that_happens():
    p = cd.preview("conn-aaaaaaaaaaaa", PIPELINES, [incident("inc-1", "sales_etl", "AWAITING_APPROVAL")])
    text = " ".join(cd.consequences(p))
    for words in ("2 pipeline(s) will be unregistered", "`orders_etl`", "`sales_etl`", "declarations",
                  "1 incident(s) with a plan waiting for approval or about to run will be BLOCKED",
                  "credentials", "write-access check", "AI consent", "Nothing is sent to Airflow",
                  "stay readable until retention", "cannot be undone"):
        assert words in text, words
    none = " ".join(cd.consequences(cd.preview("conn-cccccccccccc", PIPELINES, [])))
    assert "No pipeline is registered from this connection" in none and "No plan is waiting" in none


def test_a_recovery_in_flight_disables_delete_with_the_reason():
    for state in ("EXECUTING", "EXECUTION_UNCERTAIN", "RECONCILING"):
        p = cd.preview("conn-aaaaaaaaaaaa", PIPELINES, [incident("inc-9", "sales_etl", state)])
        assert p.in_flight == ["inc-9"]
        reason = cd.in_flight_reason(p)
        assert reason and "in flight" in reason and "inc-9" in reason and "finished" in reason


def test_the_typed_name_must_match_exactly():
    assert cd.confirmed("Old Airflow", "Old Airflow")
    assert cd.confirmed("  Old Airflow ", "Old Airflow")  # surrounding spaces only
    for typed in ("", "old airflow", "Old", "Old Airflow!", "conn-aaaaaaaaaaaa"):
        assert not cd.confirmed(typed, "Old Airflow"), typed
    assert not cd.confirmed("", "")  # an empty name never confirms

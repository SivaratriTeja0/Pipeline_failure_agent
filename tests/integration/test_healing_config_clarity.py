"""Found in the demo: healing switched on for a pipeline with no allowed actions.

- The register API refuses healing_enabled=true with no allowed actions (healing could never run), so the
  Register Pipeline form cannot save it either.
- A plan blocked because the action is not allowed for the pipeline is shown as "healing is off" (not as a generic
  safety block), like the other switches; the tracker matches the policy's check names, not their wording.
- Failed Runs offers "Diagnose again" only when a re-triage would be accepted, and says why when it would not.
"""

import pytest

from core.models.enums import IncidentState
from core.remediation.progress import build_progress
from tests.integration.test_guided_fix import RUN, accept, card_of, diagnose, guided_api
from tests.integration.test_retriage_supersede import set_healing, triage


def test_healing_on_with_no_allowed_actions_is_refused():
    api, _ = guided_api(live=False)
    reg = api.get("/pipelines/sales_etl").json()
    refused = api.post("/pipelines/register", who="human-admin", json={**reg, "healing_enabled": True,
                                                                        "allowed_actions": []})
    assert refused.status_code == 422 and "allowed action" in refused.text
    assert api.post("/pipelines/register", who="human-admin",
                    json={**reg, "healing_enabled": False, "allowed_actions": []}).status_code == 201


@pytest.mark.parametrize("reason", [
    "action_allowed_for_pipeline: RETRY_FAILED_TASK not in the pipeline's allowed_actions",
    "healing_enabled_global: HEALING_ENABLED=false",
    "healing_enabled_pipeline: pipeline sales_etl has healing_enabled=false",
    "not_halted: healing halted by an administrator",
    "healing halted: maintenance window",
])
def test_every_healing_switch_is_shown_as_healing_off(reason):
    from core.models.enums import ExecutionStatus
    from tests.integration.test_guided_fix import _plan

    plan = _plan(execution_status=ExecutionStatus.BLOCKED, block_reason=reason)
    progress = build_progress(plan.incident_id, IncidentState.BLOCKED, [], plan)
    fixing = next(s for s in progress.stages if s.key == "fixing")
    assert progress.healing_off is True and fixing.label == "Not fixed: healing off"
    assert reason in progress.outcome.what_happened


def test_a_real_safety_block_is_not_shown_as_healing_off():
    from core.models.enums import ExecutionStatus
    from tests.integration.test_guided_fix import _plan

    plan = _plan(execution_status=ExecutionStatus.BLOCKED,
                 block_reason="run_state_failed: the run is no longer failed; healing_enabled_pipeline is fine")
    assert build_progress(plan.incident_id, IncidentState.BLOCKED, [], plan).healing_off is False


def test_diagnose_again_is_offered_only_when_a_retriage_would_be_accepted():
    api, cid = guided_api(live=False)
    set_healing(api, False)

    def row():
        return next(i for i in api.get(f"/airflow-connections/{cid}/failed-runs").json()["items"]
                    if i["dag_run_id"] == RUN)

    first = diagnose(api)
    assert accept(api, card_of(api, first)).status_code == 409  # healing off: approval refused (SPEC L5, I22)
    set_healing(api, True)  # voids the stale plan (I22): BLOCKED
    set_healing(api, False)
    assert row()["can_retriage"] is True and row()["retriage_note"] == ""
    second = triage(api)["incident_id"]  # cycle 2 of MAX_HEALING_CYCLES=2
    assert accept(api, card_of(api, second)).status_code == 409
    # An ADMIN halt blocks the plan without changing the healing setup, so the cycle limit applies (SPEC Part N; a
    # setup change would give the run its own budget once: tests/remediation/test_setup_after_diagnosis.py).
    assert api.post("/admin/healing/halt", who="human-admin", json={"reason": "test"}).status_code == 200
    assert row()["latest_state"] == "BLOCKED"
    at_limit = row()
    assert at_limit["can_retriage"] is False and "MAX_HEALING_CYCLES" in at_limit["retriage_note"]

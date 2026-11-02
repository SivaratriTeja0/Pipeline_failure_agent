"""SPEC L5 (distinct people for HIGH risk), from the third new-user walkthrough (2026-11-02): an approval that is
recorded but does not count as a second person says why, and how to get one that does. Shown only: no count changes."""

import pytest

from core.models.enums import PrincipalType, Role
from security.auth import OPERATOR_CLI, create_principal
from tests.api_helpers import build_api

HOW = ("Another approval must come from an approver whose APPROVER role was given by someone else: another HUMAN "
       "ADMIN, or the operator with the CLI. Giving the role again to the same person does not change who gave it.")


def _api(granted_by: dict[str, str], created_by: dict[str, str]):
    api = build_api(scenario="multi_failure")
    for name in ("ann", "ben"):
        api.tokens[name] = create_principal(api.container.principals, name, PrincipalType.HUMAN,
                                            frozenset({Role.APPROVER}), created_by=created_by[name],
                                            granted_by=granted_by[name])[1]
    assert api.register("orders_etl", environment="production", approver_ids=["ann", "ben"]).status_code == 201
    incident_id = api.triage("multi_failure").json()["incident_id"]
    view = api.plan(incident_id)
    assert view["plan"]["risk_level"] == "HIGH" and view["approvals_required"] == 2
    return api, incident_id, view


def _approve(api, view, who):
    r = api.post(f"/remediation/{view['plan']['remediation_id']}/approve", who=who, json=api.approval_body(view))
    assert r.status_code == 200, r.text
    return r.json()


@pytest.mark.parametrize("granted_by, created_by, why", [
    ({"ann": "human-admin", "ben": "human-admin"}, {"ann": "human-admin", "ben": "human-admin"},
     "ann and ben were both given APPROVER by human-admin"),
    ({"ann": "human-admin", "ben": "ann"}, {"ann": "human-admin", "ben": "human-admin"}, "ann gave ben APPROVER"),
    ({"ann": "human-admin", "ben": "other-admin"}, {"ann": "human-admin", "ben": "ann"}, "ann created ben's account"),
])
def test_an_approval_that_does_not_count_says_why(granted_by, created_by, why):
    api, incident_id, view = _api(granted_by, created_by)
    first = _approve(api, view, "ann")
    assert first["not_counted"] == [] and first["approvals"] == 1
    api.clock.sleep(1)  # ben approves after ann
    second = _approve(api, api.plan(incident_id), "ben")
    assert second["complete"] is False and second["approvals"] == 1  # the count is unchanged (L5)
    reason = f"ben's approval is recorded but does not count as a second person: {why}. {HOW}"
    assert second["not_counted"] == [{"principal_id": "ben", "reason": reason}]
    assert api.plan(incident_id)["approvals_not_counted"] == [{"principal_id": "ben", "reason": reason}]
    assert api.state.clears() == []


def test_approvals_that_count_show_no_note():
    api, incident_id, view = _api({"ann": "human-admin", "ben": OPERATOR_CLI}, {"ann": "human-admin",
                                                                                 "ben": OPERATOR_CLI})
    _approve(api, view, "ann")
    assert api.plan(incident_id)["approvals_not_counted"] == []
    assert _approve(api, api.plan(incident_id), "ben")["complete"] is True

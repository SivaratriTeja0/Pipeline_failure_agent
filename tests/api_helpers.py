"""Harness for API tests: the real FastAPI app over an in-memory SQLite database, wired to
FAKE AIRFLOW (DEMO) in-process, with bearer-token principals for every role x type.

In LIVE, healing runs only through a connection's own, verified write access (SPEC B5), so ``register`` first does
what a customer does: Connect a platform (read account), save separate write credentials (HUMAN ADMIN), import the
pipeline, and Test write access. The connection reaches FAKE AIRFLOW through the SSRF-guarded client under a
public-looking name."""

from dataclasses import dataclass, field
from typing import Any

from fastapi.testclient import TestClient

from api.container import AppContainer
from api.routes import create_app
from core.config import Settings
from core.models.enums import PrincipalType, Role
from core.models.remediation import compute_plan_hash
from demo.fake_airflow.app import create_app as create_fake_airflow
from demo.fake_airflow.state import FakeAirflowState, load_scenario
from demo.scenarios.run_triage import FAILURE_PAYLOADS
from notifications.notifier import ConsoleNotifier, FanoutNotifier
from security.auth import create_principal
from tests import store_backend
from tests.healing_helpers import HERO_RUN, LIVE_ENV, Clock

ROLES = (Role.VIEWER, Role.ENGINEER, Role.APPROVER, Role.ADMIN)
TYPES = (PrincipalType.HUMAN, PrincipalType.SERVICE)
MATRIX = [(t, r) for t in TYPES for r in ROLES]


def pid(ptype: PrincipalType, role: Role) -> str:
    return f"{ptype.value.lower()}-{role.value.lower()}"


LIVE_HOST = "https://airflow.customer.example"
LIVE_READER = {"username": "customer-reader", "password": "reader-password-example"}
LIVE_WRITER = {"username": "customer-writer", "password": "writer-password-example"}
IMPORT_ANSWER = {"writes": "upsert", "repeat_safe": "yes", "state": "none", "overlap": "not_allowed"}


def public_resolver(host: str, port: int) -> list[str]:
    return ["93.184.216.34"]


# Listed approvers for the demo pipeline: the HUMAN APPROVER principal plus alice. SPEC L5: approver_ids may list
# only enabled HUMAN principals holding APPROVER (a SERVICE approver is refused at registration).
LISTED = ["alice", pid(PrincipalType.HUMAN, Role.APPROVER)]


@dataclass
class Api:
    client: TestClient
    container: AppContainer
    state: FakeAirflowState
    clock: Clock
    tokens: dict[str, str] = field(default_factory=dict)
    console: ConsoleNotifier | None = None
    live: bool = False
    connection_id: str | None = None
    write_verified: bool = False

    def h(self, who: str | None) -> dict[str, str]:
        return {} if who is None else {"Authorization": f"Bearer {self.tokens[who]}"}

    def get(self, path: str, who: str | None = "alice", **kw: Any):
        return self.client.get(path, headers=self.h(who), **kw)

    def post(self, path: str, who: str | None = "alice", json: Any = None, **kw: Any):
        return self.client.post(path, headers=self.h(who), json=json, **kw)

    # ------------------------------------------------------------------ scenario helpers

    def connect_live(self, pipeline_id: str) -> str:
        """LIVE: the pipeline imported through Connect a platform, with verified write access (SPEC B5)."""
        if self.connection_id is None:
            created = self.post("/airflow-connections", who="human-engineer", json={
                "name": "Customer Airflow", "base_url": LIVE_HOST, "environment": "production", **LIVE_READER})
            assert created.status_code == 201, created.text
            self.connection_id = created.json()["connection_id"]
            saved = self.client.put(f"/airflow-connections/{self.connection_id}/write-credentials",
                                    headers=self.h("human-admin"), json={"token": None, **LIVE_WRITER})
            assert saved.status_code == 200, saved.text
        cid = self.connection_id
        existing = self.container.repo.get_pipeline(pipeline_id)
        if existing is None or existing.connection_id != cid:
            dags = {d["pipeline_id"]: d["task_ids"] for d in self.get(f"/airflow-connections/{cid}/dags").json()["dags"]}
            imported = self.post(f"/airflow-connections/{cid}/pipelines", who="human-engineer", json={
                "pipeline_id": pipeline_id, "answers": {t: IMPORT_ANSWER for t in dags[pipeline_id]}})
            assert imported.status_code == 201, imported.text
        if not self.write_verified:
            checked = self.post(f"/airflow-connections/{cid}/test-write", who="human-admin")
            assert checked.status_code == 200 and checked.json()["status"] == "verified", checked.text
            self.write_verified = True
        return cid

    def register(self, pipeline_id: str = "sales_etl", healing: bool = True, **overrides: Any):
        from demo.scenarios.registrations import ORDERS_ETL, SALES_ETL

        if self.live:
            self.connect_live(pipeline_id)
        base = ORDERS_ETL if pipeline_id == "orders_etl" else SALES_ETL
        body = base.model_copy(update={"healing_enabled": healing, "approver_ids": LISTED, **overrides})
        return self.post("/pipelines/register", who="human-admin", json=body.model_dump(mode="json"))

    def triage(self, scenario: str = "hero_transient_network", who: str = "alice", **payload: Any):
        failure = {"dag_id": "sales_etl", "dag_run_id": HERO_RUN, "state": "failed",
                   **FAILURE_PAYLOADS[scenario], **payload}
        return self.post("/triage", who=who, json={"pipeline_id": failure["dag_id"], "failure": failure})

    def plan(self, incident_id: str) -> dict[str, Any]:
        plans = self.get(f"/incidents/{incident_id}/remediation").json()["plans"]
        return plans[0]

    def approval_body(self, view: dict[str, Any], **overrides: Any) -> dict[str, Any]:
        plan = view["plan"]
        return {"plan_version": plan["plan_version"], "displayed_plan_hash": view["server_plan_hash"],
                "conditions_acknowledged": [c["condition_id"] for c in plan["conditions"]], **overrides}

    def hero_plan(self) -> tuple[str, dict[str, Any]]:
        assert self.register().status_code == 201
        response = self.triage()
        assert response.status_code == 201, response.text
        incident_id = response.json()["incident_id"]
        return incident_id, self.plan(incident_id)


def build_api(*, live: bool = False, env: dict[str, str] | None = None, scenario: str = "hero_transient_network",
              clear_behavior: str = "success", demo_auth: bool = False, provider: Any = None,
              url_resolver: Any = None, connection_transport: Any = None) -> Api:
    clock = Clock()
    state = load_scenario(scenario)
    state.clear_behavior = clear_behavior
    state.sim_clock = clock
    pinned = (env or {}).get("DATABASE_URL")  # a test that pins its database keeps it; others follow TEST_STORE
    base = {"DATABASE_URL": pinned or store_backend.database_url(), "HEALING_ENABLED": "true",
            "AUTH_PROVIDER": "demo" if demo_auth else "token",
            "HEALING_EXECUTION_MODE": "LIVE" if live else "DRY_RUN", "DEMO_MODE": "false" if live else "true",
            "UI_BASE_URL": "https://triage-ui.example.internal",
            "DEPLOYMENT_CUSTOMER_ID": "test-deployment"}  # SPEC A8: required outside DEMO_MODE
    if live:  # SPEC B5: no AIRFLOW_WRITE_*, a valid key; healing goes through a connection (Api.connect_live)
        base.update(LIVE_ENV)
        url_resolver = url_resolver or public_resolver
    full_env = {**base, **(env or {})}
    settings = Settings.from_env(full_env)
    fake = create_fake_airflow(state)
    console = ConsoleNotifier()
    container = AppContainer(
        settings, full_env, clock=clock, sleep=clock.sleep,
        airflow_http=TestClient(fake, base_url="http://fake-airflow"),
        airflow_write_http=TestClient(fake, base_url="http://fake-airflow"),
        fake_airflow_state=state, notifier=FanoutNotifier([console]), provider=provider,
        url_resolver=url_resolver, connection_transport=connection_transport)
    api = Api(client=TestClient(create_app(container, start_background=False)), container=container, state=state,
              clock=clock, console=console, live=live)
    if live and connection_transport is None:  # the connection's guarded client reaches FAKE AIRFLOW in-process
        container.connections._transport = container.fake_read_http._transport
    if not demo_auth:
        principals = {"alice": (PrincipalType.HUMAN, frozenset({Role.ENGINEER, Role.APPROVER})),
                      "carol": (PrincipalType.HUMAN, frozenset({Role.APPROVER}))}
        principals.update({pid(t, r): (t, frozenset({r})) for t, r in MATRIX})
        for name, (ptype, roles) in principals.items():
            _, api.tokens[name] = create_principal(container.principals, name, ptype, roles)
    api.client.__enter__()  # run the lifespan (startup reconciliation, dedup index rebuild)
    return api


def plan_hash(view: dict[str, Any]) -> str:
    from core.models.remediation import RemediationPlan

    return compute_plan_hash(RemediationPlan.model_validate(view["plan"]))

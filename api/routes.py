"""HTTP API (spec Part O). Every endpoint except /health requires authentication; the webhook is
authenticated by its HMAC signature instead.

Identity comes only from the configured AuthProvider (bearer token, or the demo header in DEMO MODE).
Role checks happen here and again inside the healing services (defence in depth):

  read endpoints                         any authenticated principal (HUMAN or SERVICE)
  POST /triage                           ENGINEER or ADMIN (HUMAN or SERVICE, e.g. an agent account)
  POST /pipelines/register               ENGINEER or ADMIN; enabling healing requires a HUMAN ADMIN
  POST /feedback, fix-applied, close     HUMAN ENGINEER or ADMIN
  approve                                HUMAN APPROVER listed as pipeline approver (at diagnosis and now); never
                                         ADMIN alone (SPEC L5)
  reject                                 a listed approver, or a HUMAN ADMIN
  cancel                                 HUMAN ENGINEER, APPROVER or ADMIN
  POST /admin/healing/halt               HUMAN ADMIN
  POST /airflow-connections, /test, onboarding  ENGINEER or ADMIN; write credentials: HUMAN ADMIN only
  PUT /airflow-connections/{id}/read-credentials  ENGINEER or ADMIN (new credential version; blocks open plans)
  PUT / DELETE /airflow-connections/{id}/write-credentials  HUMAN ADMIN (new credential version; blocks open plans)
  POST /incidents/{id}/recheck           HUMAN ENGINEER or ADMIN (read-only re-check of an attested fix, or of a
                                        cause an incident is waiting on, SPEC Z4.1)
  POST /remediation/{id}/request-approval  any HUMAN (notifies approvers; changes nothing)
  POST /pipelines/{id}/healing-setup-request  HUMAN ENGINEER or ADMIN (one notice, rate-limited; changes nothing)
  /principals (list, create, roles, disable, enable, reset-password)  HUMAN ADMIN (SPEC Part O; nothing deletes)
  a one-time password                    allows only POST /auth/password until it is changed

An approved plan executes in a background task after the approval response is returned; the
approval call itself never dispatches anything synchronously.
"""

import json
from collections.abc import Callable
from contextlib import asynccontextmanager
from typing import Any

from fastapi import BackgroundTasks, Body, Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field, StrictBool, ValidationError

from actions.approval.service import ApprovalError
from actions.approval.service import blocking_reasons as approval_blocking_reasons
from actions.store import StoreError
from adapters.base.interfaces import AdapterError
from adapters.generic.adapter import GenericAdapter, ManualEvidence
from adapters.airflow.ui_links import airflow_ui_links
from api.auto_recheck import auto_recheck_settings
from api.connections import ConnectionRequestError, RateLimiter, task_defaults
from api.platforms import platforms
from api.container import FAKE_AIRFLOW_LABEL, AppContainer
from api.metrics import CONTENT_TYPE, render_metrics
from api.webhooks import SIGNATURE_HEADER, verify_webhook
from api.limits import limits_payload
from api.sign_in_limits import WINDOW as FAILED_SIGN_IN_WINDOW, FailedSignInLimit
from api.healing_setup import (CHECKLIST_NOTE, SetupRequestLimiter, healing_checklist, missing_for_healing,
                               task_checklist)
from api.plain_errors import operator_hint
from api.read_check import plain_read_failure
from notifications.notifier import NOTE_MAX, approver_self_added_notification, clean_note, healing_setup_notification
from core.evidence.conventions import BASIS_INFERRED, cause_cleared_basis
from core.evidence.explorer import build_evidence_view
from core.evidence.integrity import IntegrityStatus, check_integrity, recorded_digests
from core.incidents.dedup import DedupOutcome
from core.logging_setup import get_logger
from core.models.auth import Principal
from core.models.enums import (
    ApprovalStatus,
    AuditEventType,
    ExecutionStatus,
    IncidentState,
    PrincipalType,
    RemediationClass,
    Role,
)
from core.models.base import RUN_ID_PATTERN, TASK_ID_PATTERN
from core.models.guided import PlatformLink, SolutionCard, TaskAnswers
from core.models.pipeline import PipelineRegistration
from core.models.policy import TaskExecutionPolicy
from core.onboarding import (MARKER_TIP, QUESTION_HELP, OnboardingError, answers_from_policy, policy_from_answers,
                             registration_from_answers)
from core.models.remediation import RemediationPlan, compute_plan_hash
from core.models.report import UniversalTriageReport
from core.remediation.audit import verify_audit_chain
from core.trusted_proxies import limiter_key, parse_trusted_proxies, resolve_client
from core.remediation.outcome import ended_by_dry_run_only
from core.remediation.progress import build_progress
from core.remediation.solution_card import HEALING_NOT_SET_UP, primary_action_for
from core.safety.check_declaration import CheckTaskDeclaration, check_declaration_view
from core.safety.declaration import DeclarationError, IdempotencyDeclaration, declaration_view
from evaluation.feedback import feedback_accuracy, similar_incidents
from security.auth import AuthProviderUnavailableError, LoginError, PasswordPolicyError, TokenAuthProvider
from security.user_admin import UserAdmin, UserAdminError
from security.secret_store import SecretStoreError
from tools.invoker import tool_availability

_log = get_logger(__name__)
# Build version reported by /health so a UI can tell it is talking to an older API process (A-01).
API_VERSION = "0.7.0"
READERS = frozenset(Role)
ENGINEERS = frozenset({Role.ENGINEER, Role.ADMIN})


# ----------------------------------------------------------------------------- request bodies


class AirflowRef(BaseModel):
    """Diagnose: point at a failed task; the server builds the failure from Airflow's own records."""

    model_config = ConfigDict(extra="forbid")

    dag_run_id: str = Field(pattern=RUN_ID_PATTERN)
    task_id: str = Field(pattern=TASK_ID_PATTERN)


class TriageRequest(BaseModel):
    pipeline_id: str
    failure: dict[str, Any] | None = Field(default=None,
                                           description="platform failure payload (e.g. Airflow callback context)")
    airflow_ref: AirflowRef | None = Field(default=None, description="Diagnose: built server-side, read-only")
    manual_evidence: list[ManualEvidence] = Field(default_factory=list, description="generic platform only")


class Credentials(BaseModel):
    """Credential fields. Each value is a literal (encrypted at rest) or an env:VARIABLE_NAME reference.
    Never echoed back: responses carry only a connection view."""

    model_config = ConfigDict(extra="forbid")

    username: str | None = Field(default=None, max_length=256)
    password: str | None = Field(default=None, max_length=1024)
    token: str | None = Field(default=None, max_length=4096)


class ConnectionRequest(Credentials):
    platform: str = Field(default="airflow", max_length=32)  # SPEC Z3.2: GET /platforms lists the supported ones
    name: str = Field(min_length=1, max_length=128)
    base_url: str = Field(min_length=1, max_length=2048)
    api_version: str | None = Field(default=None, max_length=8)  # None: detected by Connect's check
    environment: str = Field(min_length=1, max_length=64)
    web_url: str | None = Field(default=None, max_length=2048)


class DeclarationRequest(BaseModel):
    """SPEC F1: both statements must be an explicit JSON true. Identity and time are never taken from the body:
    unknown fields (declared_by, declared_at, ...) are ignored and logged."""

    model_config = ConfigDict(extra="ignore")

    same_final_state: StrictBool
    no_external_side_effects: StrictBool


class WebUrlRequest(BaseModel):
    """The address people open Airflow at in a browser, when it differs from the API address. null clears it."""

    model_config = ConfigDict(extra="forbid")

    web_url: str | None = Field(default=None, max_length=2048)


class OnboardRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pipeline_id: str
    pipeline_name: str | None = Field(default=None, max_length=250)
    environment: str | None = Field(default=None, max_length=64)
    answers: dict[str, TaskAnswers]


class FeedbackRequest(BaseModel):
    incident_id: str
    feedback_status: str = Field(pattern="^(CONFIRMED|INCORRECT|PARTIALLY_CORRECT)$")
    actual_root_cause: str | None = Field(default=None, max_length=2000)
    human_note: str | None = Field(default=None, max_length=2000)


class CheckDeclarationRequest(BaseModel):
    """SPEC L9a: every statement must be an explicit JSON true. Identity and time are never taken from the body:
    unknown fields (declared_by, declared_at, ...) are ignored and logged."""

    model_config = ConfigDict(extra="ignore")

    covered_task_ids: list[str] = Field(min_length=1, max_length=50)
    checks_covered_data: StrictBool
    writes_nothing: StrictBool
    fails_when_check_fails: StrictBool


class ReasonRequest(BaseModel):
    reason: str = Field(min_length=1, max_length=2000)


class NoteRequest(BaseModel):
    note: str = Field(min_length=1, max_length=2000)


class HealingSetupRequest(BaseModel):
    """SPEC Part O, Q: only an optional note. Who asked, when and what is missing come from the server."""

    note: str | None = Field(default=None, max_length=NOTE_MAX)


PUBLIC_PATHS = frozenset({"/health"})  # the only endpoint without authentication (SPEC Part O)
UNLISTED_FORWARDING_WARNING = ("X-Forwarded-For received but TRUSTED_PROXIES and TRUSTED_UI_SERVERS are empty: if a "
                               "reverse proxy or the agent's UI is in front, list it")


class NewPrincipalRequest(BaseModel):
    """SPEC Part O: a HUMAN principal and its roles. Who creates it comes from the auth layer, never from here."""

    principal_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.@\-]{0,127}$")
    roles: list[Role] = Field(min_length=1, max_length=len(Role))


class LLMConsentRequest(BaseModel):
    """SPEC B3: a strict yes or no. Who changed it comes from the auth layer."""

    llm_consent: StrictBool


class RolesRequest(BaseModel):
    roles: list[Role] = Field(min_length=1, max_length=len(Role))


class LoginRequest(BaseModel):
    """Credentials for password sign-in. Identity is proven by the password, then carried only by the
    issued session token; no other endpoint accepts an identity from a request body."""

    model_config = ConfigDict(extra="forbid")

    principal_id: str = Field(min_length=1, max_length=128)
    password: str = Field(min_length=1, max_length=1024)


class PasswordChangeRequest(BaseModel):
    """Self-service password change for the authenticated principal (never names another principal)."""

    model_config = ConfigDict(extra="forbid")

    current_password: str = Field(min_length=1, max_length=1024)
    new_password: str = Field(min_length=1, max_length=1024)


# ----------------------------------------------------------------------------- app factory


def create_app(container: AppContainer, *, start_background: bool = True) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        container.rebuild_index()
        with container.lock:
            for orchestrator in container.all_orchestrators():
                orchestrator.startup()  # reconcile QUEUED / RUNNING / UNCERTAIN plans; never re-dispatch
        poller = None
        if start_background and container.settings.poller_enabled:  # SPEC Z11.2: on by default, read-only
            from api.poller import FailurePoller

            poller = FailurePoller(container, interval=float(container.settings.poll_interval_seconds))
            container.poller = poller
            poller.start()
        registrar = None
        if start_background and container.settings.auto_register_pipelines:  # SPEC Z11.1: healing stays off
            from api.auto_register import AutoRegistrar

            registrar = AutoRegistrar(container, container.settings.auto_register_minutes)
            container.auto_registrar = registrar
            registrar.start()
        rechecker = None
        auto = auto_recheck_settings(container.env) if start_background else None
        if auto is not None:  # optional, default off: read-only re-checks of attested fixes
            from api.auto_recheck import AutoRechecker

            rechecker = AutoRechecker(container, *auto)
            rechecker.start()
        waiter = None
        if start_background and container.settings.wait_recheck_minutes > 0:  # SPEC Z4.1: read-only re-checks
            from api.auto_recheck import WaitRechecker

            waiter = WaitRechecker(container, container.settings.wait_recheck_minutes)
            waiter.start()
        yield
        if waiter is not None:
            waiter.stop()
        if poller is not None:
            poller.stop()
            container.poller = None
        if registrar is not None:
            registrar.stop()
            container.auto_registrar = None
        if rechecker is not None:
            rechecker.stop()

    # SPEC Part O: outside DEMO_MODE the interactive API docs and the OpenAPI schema are not served
    docs = container.settings.demo_mode
    app = FastAPI(title="Pipeline Failure Triage & Human-Approved Self-Healing", version=API_VERSION, lifespan=lifespan,
                  docs_url="/docs" if docs else None, redoc_url="/redoc" if docs else None,
                  openapi_url="/openapi.json" if docs else None)
    app.state.container = container
    c = container

    unlisted_forwarding = {"warned": False}

    @app.middleware("http")
    async def warn_forwarded_without_lists(request: Request, call_next):
        """SPEC Part M: X-Forwarded-For arriving while both lists are empty usually means a proxy or the UI is in
        front but not listed. One warning per process, without the value; the header is still ignored."""
        if (not c.settings.trusted_proxies and not c.settings.trusted_ui_servers
                and not unlisted_forwarding["warned"] and "x-forwarded-for" in request.headers):
            unlisted_forwarding["warned"] = True
            _log.warning("forwarded_for_without_trusted_lists", extra={"detail": UNLISTED_FORWARDING_WARNING})
        return await call_next(request)

    @app.middleware("http")
    async def never_store(request: Request, call_next):
        """Every endpoint but /health needs authentication; its responses (incidents, plans, audit, principals,
        one-time passwords, and refusals) are never kept by a browser or a cache, whatever sits in front."""
        response = await call_next(request)
        if request.url.path not in PUBLIC_PATHS:
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.exception_handler(ApprovalError)
    async def approval_error(request: Request, exc: ApprovalError) -> JSONResponse:
        return JSONResponse({"detail": str(exc)}, status_code=exc.status)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        # Never echo request input back: a body may hold credentials (e.g. Connect a platform).
        errors = [{"loc": list(e.get("loc", ())), "msg": e.get("msg", ""), "type": e.get("type", "")}
                  for e in exc.errors()]
        return JSONResponse({"detail": errors}, status_code=422)

    @app.exception_handler(ConnectionRequestError)
    async def connection_error(request: Request, exc: ConnectionRequestError) -> JSONResponse:
        body = {"detail": str(exc)} | ({"reason": exc.reason} if exc.reason else {})
        return JSONResponse(body, status_code=exc.status)

    @app.exception_handler(SecretStoreError)
    async def secret_error(request: Request, exc: SecretStoreError) -> JSONResponse:
        return JSONResponse({"detail": operator_hint(exc)}, status_code=503)

    @app.exception_handler(DeclarationError)
    async def declaration_error(request: Request, exc: DeclarationError) -> JSONResponse:
        return JSONResponse({"detail": str(exc)}, status_code=422)

    @app.exception_handler(StoreError)
    async def store_error(request: Request, exc: StoreError) -> JSONResponse:
        status = 404 if "unknown" in str(exc) else 503
        return JSONResponse({"detail": str(exc)}, status_code=status)

    @app.exception_handler(AdapterError)
    async def adapter_error(request: Request, exc: AdapterError) -> JSONResponse:
        """An orchestrator read that escaped a route: a fixed 502, and a log line with the error's type only. Its
        message and chained cause are never logged or returned (a cause can hold a snippet of Airflow's response)."""
        _log.warning("adapter_error", extra={"error": type(exc).__name__, "path": request.url.path})
        return JSONResponse({"detail": "Airflow could not be read"}, status_code=502)

    # ------------------------------------------------------------------ authentication

    def authenticated(request: Request) -> Principal:
        try:
            principal = c.auth.authenticate(request)
        except AuthProviderUnavailableError as exc:
            raise HTTPException(503, "authentication provider unavailable") from exc
        if principal is None:
            raise HTTPException(401, "authentication required", headers={"WWW-Authenticate": "Bearer"})
        if principal.auth_method == "password" and c.login is not None and request.url.path != "/auth/password":
            try:  # SPEC Part O: a one-time password allows nothing but changing it
                must_change = c.login.must_change(principal.principal_id)
            except Exception as exc:  # an unreadable mark fails closed
                raise HTTPException(503, "authentication provider unavailable") from exc
            if must_change:
                raise HTTPException(403, "change your password first: a one-time password allows only "
                                         "POST /auth/password")
        return principal

    def require(roles: frozenset[Role], *, human: bool = False) -> Callable[..., Principal]:
        def dependency(principal: Principal = Depends(authenticated)) -> Principal:
            if human and principal.principal_type is not PrincipalType.HUMAN:
                raise HTTPException(403, "this action requires a HUMAN principal")
            if not principal.roles & roles:
                raise HTTPException(403, f"requires one of {sorted(r.value for r in roles)}")
            return principal
        return dependency

    reader = Depends(require(READERS))
    engineer = Depends(require(ENGINEERS))
    human_engineer = Depends(require(ENGINEERS, human=True))
    human_admin = Depends(require(frozenset({Role.ADMIN}), human=True))
    any_principal = Depends(authenticated)  # approve/reject/cancel: role checks live in ApprovalService

    def registration(pipeline_id: str) -> PipelineRegistration:
        reg = c.repo.get_pipeline(pipeline_id)
        if reg is None:
            raise HTTPException(404, f"pipeline {pipeline_id} is not registered")
        return reg

    def orchestrator_for(reg: PipelineRegistration):
        orch = c.orchestrator_for_registration(reg)
        if orch is None:
            raise HTTPException(503, f"platform {reg.platform!r} is not configured")
        return orch

    def plan_view(plan: RemediationPlan) -> dict[str, Any]:
        orch = c.orchestrator("airflow") or c.orchestrator("generic")
        required = orch.approvals.required(plan) if orch else 1
        approvals = c.store.approvals_for(plan.remediation_id)
        # SPEC L1: show the approver why the cause is considered cleared, with each item's basis. Read from the
        # evidence store and checked against the digest recorded when it was stored; anything not verified is shown
        # as such and never as DIRECT.
        try:
            stored = c.store.get_incident(plan.incident_id).evidence
        except StoreError:
            stored = []
        by_id = {e.evidence_id: e for e in stored}
        integrity = check_integrity(stored, recorded_digests(c.audit.events(plan.incident_id)))
        cause_cleared = []
        for i in plan.cause_cleared_evidence_ids:
            item, status = by_id.get(i), integrity.get(i, IntegrityStatus.NOT_RECORDED)
            trusted = item is not None and status is IntegrityStatus.OK
            cause_cleared.append({
                "evidence_id": i, "integrity": status.value if item is not None else "NOT_FOUND",
                "basis": cause_cleared_basis(item.metadata) if trusted else BASIS_INFERRED,
                "reliability": item.reliability.value if item is not None else None,
                "description": item.description if item is not None else "(evidence not found)"})
        return {"plan": plan.model_dump(mode="json"), "server_plan_hash": compute_plan_hash(plan),
                "cause_cleared": cause_cleared,
                "approvals_required": required,
                "valid_approvals": len(orch.approvals.valid_approvals(plan)) if orch else 0,
                "approvals_not_counted": orch.approvals.uncounted_approvals(plan) if orch else [],
                "approval_records": [a.public_view() for a in approvals],  # never the credential fingerprint
                "executed": plan.executed, "not_executed_banner": not plan.executed}

    def dry_run_complete(record: Any) -> bool:
        """Display only: the incident ended solely because a DRY_RUN finished (structured data; nothing written)."""
        return ended_by_dry_run_only(record.state, c.audit_store.for_incident(record.incident_id),
                                     c.store.plans_for_incident(record.incident_id))

    def dry_run_complete_for(incident_id: str) -> bool:
        try:
            return dry_run_complete(c.store.get_incident(incident_id))
        except StoreError:
            return False

    def live_report(report: UniversalTriageReport) -> dict[str, Any]:
        """The stored report overlaid with live incident and plan state."""
        data = report.model_dump(mode="json")
        try:
            record = c.store.get_incident(report.incident_id)
            data["incident_state"] = record.state.value
        except StoreError:
            return data
        if report.remediation_plan is not None:
            plan = c.store.get_plan(report.remediation_plan.remediation_id)
            data["remediation_plan"] = plan.model_dump(mode="json")
            data["approval_status"] = plan.approval_status.value
            data["healing_status"] = plan.execution_status.value
            data["verification_status"] = plan.verification_status.value
            data["verification_depth"] = plan.verification_depth.value
        return data

    def all_live_reports() -> list[dict[str, Any]]:
        return [live_report(r) for r in c.repo.latest_reports()]

    # ------------------------------------------------------------------ intake (triage + webhook + poller)

    def intake(reg: PipelineRegistration, failure: dict[str, Any], manual: list[ManualEvidence],
               source: str, *, retriage: bool = False) -> dict[str, Any]:
        """``retriage`` is set only for an explicit, human re-triage (POST /triage, Diagnose). Then a duplicate of an
        incident with no active plan opens a new incident that supersedes it (SPEC Part N). Webhook and poller
        intake never supersede, so they cannot undo a person's rejection or a block by re-triaging on every sweep."""
        orch = orchestrator_for(reg)
        adapter = orch.adapter
        payload = {**failure, "environment": reg.environment}
        if reg.platform == "generic":
            payload.setdefault("pipeline_id", reg.pipeline_id)
        try:
            event = adapter.normalize_failure(payload)
        except (ValueError, KeyError, ValidationError) as exc:
            raise HTTPException(422, f"invalid failure payload: {exc}") from exc
        if event.pipeline_id != reg.pipeline_id:
            raise HTTPException(422, "failure payload belongs to a different pipeline")
        with c.lock:
            decision = c.index.classify(event, c.clock())
            if decision.outcome is not DedupOutcome.NEW and decision.incident_id is not None:
                head = orch.chain_head(decision.incident_id)  # a SUPERSEDED incident leads to its successor
                if retriage and decision.outcome is DedupOutcome.DUPLICATE:
                    outcome = orch.supersede(head, event, reg)
                    if isinstance(outcome, str):
                        return {"deduplicated": decision.outcome.value, "incident_id": head, "reason": outcome,
                                "retriage_refused": True, "source": source}
                    if outcome is not None:
                        report = outcome.report
                        symptoms = {s.claim_id.removeprefix("c-symptom-") for s in report.downstream_symptoms}
                        c.index.register(report.incident_id, event, c.clock(), symptoms)
                        return {"incident_id": report.incident_id, "deduplicated": None, "supersedes": head,
                                "related_incident_ids": [head], "source": source, "report": live_report(report)}
                c.index.link(decision, event)
                return {"deduplicated": decision.outcome.value, "incident_id": head,
                        "reason": decision.reason, "source": source}
            if manual and isinstance(adapter, GenericAdapter):
                adapter.upload(event.pipeline_id, event.execution_id, manual)
            result = orch.handle_failure(event, reg)
            report = result.report
            symptoms = {s.claim_id.removeprefix("c-symptom-") for s in report.downstream_symptoms}
            c.index.register(report.incident_id, event, c.clock(), symptoms)
        return {"incident_id": report.incident_id, "deduplicated": None,
                "related_incident_ids": decision.related_incident_ids, "source": source,
                "report": live_report(report)}

    # ------------------------------------------------------------------ health / me / settings

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok" if c.db.ping() else "degraded", "database": c.db.ping(), "api_version": API_VERSION,
                "banners": c.banners().model_dump(mode="json"),
                "platforms": sorted(c.orchestrators),
                "server_time": c.clock().isoformat()}  # the clock expiry is enforced against (DEMO CLOCK in demo)

    @app.get("/me")
    def me(principal: Principal = reader) -> dict[str, Any]:
        return {"principal_id": principal.principal_id, "principal_type": principal.principal_type.value,
                "roles": sorted(r.value for r in principal.roles), "auth_method": principal.auth_method,
                "can_approve": principal.can_approve}

    # Per-client sliding window on sign-in (A-10): limits password guessing, scrypt CPU floods and drive-by lockouts.
    login_limiter = RateLimiter(limit=int(c.env.get("LOGIN_ATTEMPTS_PER_MINUTE") or 10), window_seconds=60)
    # validated at startup (SPEC Part M); nothing but this route reads X-Forwarded-For
    proxies = parse_trusted_proxies(",".join(c.settings.trusted_proxies))
    ui_servers = parse_trusted_proxies(",".join(c.settings.trusted_ui_servers))
    # SPEC Part M: failed sign-ins from every client together; reads no address or header
    failed_sign_ins = FailedSignInLimit(c.settings.failed_sign_ins_per_minute, c.clock)

    @app.post("/auth/login")
    def login(body: LoginRequest, request: Request) -> dict[str, Any]:
        """Password sign-in (token auth provider only). Returns a short-lived session bearer token."""
        if c.login is None:
            raise HTTPException(404, "password sign-in is available only with AUTH_PROVIDER=token")
        # SPEC Part M: one forwarded address from a UI server, the right-most untrusted hop behind a listed proxy, or
        # the TCP peer. Used for this limit and the sign-in audit only, never for any other decision.
        client, via, rejected = resolve_client(request.client.host if request.client else None,
                                               ",".join(request.headers.getlist("x-forwarded-for")), proxies,
                                               ui_servers)
        seen = {"client": client, "via": via, **({"forwarded_rejected": rejected} if rejected else {})}
        if failed_sign_ins.refusing():
            raise HTTPException(429, "too many failed sign-ins on this server; wait a minute")
        if not login_limiter.allow(limiter_key(client)):
            raise HTTPException(429, "too many sign-in attempts from this client; wait a minute")
        try:
            # No global lock: the slow password check must never stall approvals or executions (A-10).
            # PasswordLogin serialises its own failure counter.
            result = c.login.login(body.principal_id, body.password)
        except LoginError as exc:
            tripped = failed_sign_ins.record_failure()
            if tripped is not None:  # a security event, not a person's mistake
                window = int(FAILED_SIGN_IN_WINDOW.total_seconds())
                _log.warning("sign_in_flood", extra={"failed_sign_ins": tripped, "window_seconds": window})
                c.audit.record(incident_id="auth:server", actor="SYSTEM", event_type=AuditEventType.SIGN_IN_FLOOD,
                               payload={"failed_sign_ins": tripped, "window_seconds": window})
            if exc.principal_known:
                c.audit.record(incident_id=f"auth:{body.principal_id}", actor="SYSTEM",
                               event_type=AuditEventType.AUTH_FAILURE,
                               payload={"action": "login", "locked": exc.locked, "reason": str(exc), **seen})
            _log.warning("login_refused", extra={"locked": exc.locked})
            if exc.locked:
                raise HTTPException(429, "too many failed sign-ins; try again later") from exc
            raise HTTPException(401, "invalid credentials") from exc
        except AuthProviderUnavailableError as exc:
            raise HTTPException(503, "authentication provider unavailable") from exc
        principal = result.principal
        c.audit.record(incident_id=f"auth:{principal.principal_id}", actor=principal.audit_actor,
                       event_type=AuditEventType.LOGIN_SUCCEEDED,
                       payload={"expires_at": result.expires_at.isoformat(), **seen})
        return {"token": result.token, "token_type": "bearer", "expires_at": result.expires_at.isoformat(),
                "must_change_password": c.login.must_change(principal.principal_id),
                "principal": {"principal_id": principal.principal_id,
                              "principal_type": principal.principal_type.value,
                              "roles": sorted(r.value for r in principal.roles), "can_approve": principal.can_approve}}

    @app.post("/auth/logout")
    def logout(request: Request, principal: Principal = any_principal) -> dict[str, Any]:
        """Revokes the presented sign-in session. API tokens are not affected (disable the principal instead)."""
        token = TokenAuthProvider.bearer(request)
        revoked = bool(c.login and token and principal.auth_method == "password" and c.login.logout(token))
        if revoked:
            c.audit.record(incident_id=f"auth:{principal.principal_id}", actor=principal.audit_actor,
                           event_type=AuditEventType.LOGOUT, payload={})
        return {"signed_out": revoked}

    @app.post("/auth/password")
    def change_password(body: PasswordChangeRequest, principal: Principal = any_principal) -> dict[str, Any]:
        """Change the caller's own password. All of the caller's sign-in sessions end, including this one."""
        if c.login is None:
            raise HTTPException(404, "password sign-in is available only with AUTH_PROVIDER=token")
        if principal.principal_type is not PrincipalType.HUMAN:
            raise HTTPException(403, "SERVICE principals authenticate with API tokens only")
        actor_key = f"auth:{principal.principal_id}"
        try:
            c.login.change_password(principal.principal_id, body.current_password, body.new_password)
        except LoginError as exc:
            c.audit.record(incident_id=actor_key, actor=principal.audit_actor, event_type=AuditEventType.AUTH_FAILURE,
                           payload={"action": "change_password", "locked": exc.locked, "reason": str(exc)})
            if exc.locked:
                raise HTTPException(429, "too many failed attempts; try again later") from exc
            raise HTTPException(401, "current password is incorrect") from exc
        except PasswordPolicyError as exc:
            raise HTTPException(422, str(exc)) from exc
        except AuthProviderUnavailableError as exc:
            raise HTTPException(503, "authentication provider unavailable") from exc
        c.audit.record(incident_id=actor_key, actor=principal.audit_actor, event_type=AuditEventType.PASSWORD_CHANGED,
                       payload={"sessions_revoked": True})
        return {"changed": True, "signed_out": True}

    # ------------------------------------------------------------------ users (SPEC Part O, I27)

    def record_principal_change(event: AuditEventType, principal_id: str, by: str, actor: str,
                                change: dict[str, Any]) -> None:
        c.audit.record(incident_id=f"auth:{principal_id}", actor=actor, event_type=event,
                       payload={"principal_id": principal_id, "by": by, **change})

    users = None if c.login is None else UserAdmin(c.principals, c.login, record_principal_change)

    def user_admin() -> UserAdmin:
        if users is None:
            raise HTTPException(404, "user management is available only with AUTH_PROVIDER=token")
        return users

    def users_body(raw: dict[str, Any] | None, model: type[BaseModel], principal: Principal) -> Any:
        """Only the model's fields are used. Anything else (who acts, who created, who granted) is ignored and
        logged; who acts comes only from the auth layer. A SERVICE principal is never created here."""
        raw = raw or {}
        if str(raw.get("principal_type", "HUMAN")).upper() != "HUMAN":
            raise HTTPException(422, "SERVICE principals are created only with the CLI (python -m api.cli "
                                     "create-principal --type SERVICE)")
        ignored = sorted(set(raw) - set(model.model_fields) - {"principal_type"})
        if ignored:
            _log.warning("principal_request_identity_ignored",
                         extra={"fields": ignored, "principal": principal.principal_id})
        try:
            return model.model_validate({k: v for k, v in raw.items() if k in model.model_fields})
        except ValidationError as exc:
            raise RequestValidationError(exc.errors()) from exc

    def user_change(action: Callable[[], Any]) -> Any:
        try:
            return action()
        except UserAdminError as exc:
            raise HTTPException(exc.status, str(exc)) from exc
        except PasswordPolicyError as exc:
            raise HTTPException(422, str(exc)) from exc

    @app.get("/principals")
    def list_principals(principal: Principal = human_admin) -> dict[str, Any]:
        """Every principal with its type, roles, whether it is enabled, who created it and who gave each role."""
        return {"principals": user_admin().listing()}

    @app.post("/principals", status_code=201)
    def create_user(raw: dict[str, Any] | None = Body(None), principal: Principal = human_admin) -> dict[str, Any]:
        """A HUMAN principal with a one-time password, shown in this response only."""
        admin = user_admin()
        body = users_body(raw, NewPrincipalRequest, principal)
        created, one_time = user_change(lambda: admin.create(principal, body.principal_id, frozenset(body.roles)))
        return {"principal_id": created.principal_id, "roles": sorted(r.value for r in created.roles),
                "one_time_password": one_time, "must_change_password": True,
                "note": "Shown once and never again. Give it to the person directly; they must change it at their "
                        "first sign-in."}

    @app.put("/principals/{principal_id}/roles")
    def set_user_roles(principal_id: str, raw: dict[str, Any] | None = Body(None),
                       principal: Principal = human_admin) -> dict[str, Any]:
        admin = user_admin()
        body = users_body(raw, RolesRequest, principal)
        user_change(lambda: admin.set_roles(principal, principal_id, frozenset(body.roles)))
        return {"principal_id": principal_id, "roles": sorted(r.value for r in body.roles)}

    @app.post("/principals/{principal_id}/disable")
    def disable_user(principal_id: str, principal: Principal = human_admin) -> dict[str, Any]:
        """Immediate: every session and the bearer token of the principal stop working at the next request."""
        admin = user_admin()
        user_change(lambda: admin.disable(principal, principal_id))
        return {"principal_id": principal_id, "enabled": False,
                "note": "Every session and token of this principal stopped working now."}

    @app.post("/principals/{principal_id}/enable")
    def enable_user(principal_id: str, principal: Principal = human_admin) -> dict[str, Any]:
        admin = user_admin()
        user_change(lambda: admin.enable(principal, principal_id))
        return {"principal_id": principal_id, "enabled": True,
                "note": "Earlier sessions and tokens stay void: the person signs in again."}

    @app.post("/principals/{principal_id}/reset-password")
    def reset_user_password(principal_id: str, principal: Principal = human_admin) -> dict[str, Any]:
        admin = user_admin()
        one_time = user_change(lambda: admin.reset_password(principal, principal_id))
        return {"principal_id": principal_id, "one_time_password": one_time, "must_change_password": True,
                "note": "Shown once and never again. Their sessions ended; they must change it at the next sign-in."}

    def auth_provider_ok() -> bool:
        """Probe the auth backend (A-12): a lookup of a principal that cannot exist must answer, not fail."""
        try:
            c.auth.lookup("__auth_health_probe__")
        except AuthProviderUnavailableError:
            return False
        return True

    @app.get("/settings")
    def settings_view(principal: Principal = reader) -> dict[str, Any]:
        s = c.settings
        return {"banners": c.banners().model_dump(mode="json"),
                "kill_switches": {"HEALING_ENABLED": s.healing_enabled, "halted": c.store.is_halted()},
                "execution_mode": s.healing_execution_mode.value, "auth_provider": s.auth_provider.value,
                "auth_provider_ok": auth_provider_ok(), "demo_mode": s.demo_mode,
                "limits": {"MAX_HEALING_CYCLES": s.max_healing_cycles, "APPROVAL_TTL_MINUTES": s.approval_ttl_minutes,
                           "HIGH_RISK_APPROVALS": s.high_risk_approvals, "MAX_TASKS_CLEARED": s.max_tasks_cleared,
                           "MAX_ACTIONS_PER_DAG_PER_HOUR": s.max_actions_per_dag_per_hour},
                "verification": {"VERIFY_POLL_SECONDS": s.verify_poll_seconds,
                                 "VERIFY_TIMEOUT_SECONDS": s.verify_timeout_seconds,
                                 "caveat": "State-only verification: success does not prove the data is correct."}}

    # ------------------------------------------------------------------ pipelines

    @app.post("/pipelines/register", status_code=201)
    def register_pipeline(raw: dict[str, Any] = Body(...), principal: Principal = engineer) -> dict[str, Any]:
        # SPEC F1 and L9a: declarations are shown on GET /pipelines/{id} but can never be set or changed here; the
        # view a client sends back is dropped, never stored.
        raw.pop("idempotency_declarations", None)
        raw.pop("check_declarations", None)
        raw.pop("policy_answers", None)  # GET's read-only view of the answers: sent back, it is dropped like these
        # Register Pipeline's four questions per task (task_answers, sent on purpose): turned into policies with the
        # import mapping; every task without answers keeps the policy it was sent with (a policy the questions cannot
        # express is never rewritten). A task sent with both, disagreeing, is refused: nothing is guessed.
        task_answers = raw.pop("task_answers", None) or {}
        if not isinstance(task_answers, dict):
            raise HTTPException(422, "task_answers must map each task id to its four answers")
        try:
            answered = {task: policy_from_answers(TaskAnswers.model_validate(a))
                        for task, a in task_answers.items() if a is not None}
            sent = raw.get("task_policies") or {}
            clash = sorted(t for t, p in answered.items()
                           if t in sent and TaskExecutionPolicy.model_validate(sent[t]) != p)
            if clash:
                raise HTTPException(422, f"task_policies and task_answers disagree for {', '.join(clash)}: send one "
                                         "of them for each task. Nothing was saved.")
            raw["task_policies"] = {**sent, **{t: p.model_dump(mode="json") for t, p in answered.items()}}
            body = PipelineRegistration.model_validate(raw)
        except ValidationError as exc:
            raise RequestValidationError(exc.errors()) from exc
        if body.healing_enabled and not body.allowed_actions:
            raise HTTPException(422, "turning healing on needs at least one allowed action (e.g. RETRY_FAILED_TASK); "
                                     "with none, every plan would be blocked")
        if body.healing_enabled and not body.approver_ids:
            raise HTTPException(422, "turning healing on needs at least one approver in approver_ids; with none, "
                                     "no plan could be approved")
        existing = c.repo.get_pipeline(body.pipeline_id)
        # The Airflow connection a pipeline was imported from is set only by Connect a platform's import. A re-register
        # that omits it keeps it (otherwise the pipeline would silently be investigated against another Airflow);
        # pointing it at a different connection is refused.
        if existing is not None and existing.connection_id:
            if body.connection_id is None:
                body = body.model_copy(update={"connection_id": existing.connection_id})
            elif body.connection_id != existing.connection_id:
                raise HTTPException(409, f"pipeline {body.pipeline_id} belongs to connection {existing.connection_id}; "
                                         "import it from the other connection instead")
        elif body.connection_id is not None:
            raise HTTPException(409, "connection_id is set only by importing the pipeline from Connect a platform")
        changes_healing = body.healing_enabled and not (existing and existing.healing_enabled)
        changes_approvers = existing is not None and set(existing.approver_ids) != set(body.approver_ids)
        if (changes_healing or changes_approvers) and not (
                principal.principal_type is PrincipalType.HUMAN and principal.has_role(Role.ADMIN)):
            raise HTTPException(403, "enabling healing or changing approvers requires a HUMAN ADMIN")
        problems = approver_problems(body.approver_ids)
        if problems:  # SPEC L5: only enabled HUMAN principals holding APPROVER; nothing is saved otherwise
            raise HTTPException(422, "approver_ids may list only enabled HUMAN principals that hold APPROVER: "
                                     + "; ".join(problems) + ". Nothing was saved.")
        c.repo.save_pipeline(body, principal.principal_id)
        record_approver_change(existing, body, principal)
        c.audit.record(incident_id=f"pipeline:{body.pipeline_id}", actor=principal.audit_actor,
                       event_type=AuditEventType.PIPELINE_REGISTERED,
                       payload={"healing_enabled": body.healing_enabled,
                                "allowed_actions": [a.value for a in body.allowed_actions],
                                "approver_ids": body.approver_ids})
        orch = c.orchestrator_for_registration(body)
        if orch is not None:
            with c.lock:  # SPEC F1: a digested policy change voids plans resting on that task's declaration
                orch.registration_changed(existing, body, principal)
        return {"pipeline_id": body.pipeline_id, "registered_by": principal.principal_id}

    def approver_problems(approver_ids: list[str]) -> list[str]:
        problems = []
        for approver_id in dict.fromkeys(approver_ids):
            try:
                found = c.auth.lookup(approver_id)
                stored = c.principals.find_by_id(approver_id) if found is None else None
            except Exception as exc:  # noqa: BLE001 - fail closed: nothing is saved
                raise HTTPException(503, "the principal store is unavailable; nothing was saved") from exc
            if found is None:
                problems.append(f"{approver_id} is disabled" if stored is not None and stored.disabled
                                else f"{approver_id} is unknown")
            elif found.principal_type is not PrincipalType.HUMAN:
                problems.append(f"{approver_id} is a SERVICE principal (SERVICE principals never approve)")
            elif not found.has_role(Role.APPROVER):
                problems.append(f"{approver_id} does not hold APPROVER")
        return problems

    def record_approver_change(existing: PipelineRegistration | None, body: PipelineRegistration,
                               principal: Principal) -> None:
        """SPEC L5, Part Q: every change to approver_ids is audited; an ADMIN adding themselves also sends one
        notice through the configured channel, naming only who, which pipeline and when."""
        before = existing.approver_ids if existing is not None else []
        added = [a for a in body.approver_ids if a not in before]
        removed = [a for a in before if a not in body.approver_ids]
        if not added and not removed:
            return
        self_added = principal.principal_id in added
        when = c.clock()
        c.audit.record(incident_id=f"pipeline:{body.pipeline_id}", actor=principal.audit_actor,
                       event_type=AuditEventType.APPROVERS_CHANGED,
                       payload={"by": principal.principal_id, "pipeline_id": body.pipeline_id, "added": added,
                                "removed": removed, "self_added": self_added})
        if self_added and principal.has_role(Role.ADMIN):
            c.notifier.send(approver_self_added_notification(body.pipeline_id, principal.principal_id, when,
                                                             c.ui_base_url))

    setup_limiter = SetupRequestLimiter(c.settings.healing_setup_requests_per_pipeline_per_hour, c.clock)

    @app.post("/pipelines/{pipeline_id}/healing-setup-request", status_code=201)
    def healing_setup_request(pipeline_id: str, raw: dict[str, Any] | None = Body(None),
                              principal: Principal = human_engineer) -> dict[str, Any]:
        """SPEC Part Q: one notice through the configured channel asking for healing to be set up. It changes no
        setting, switch, credential or approval; approval never happens from a notice."""
        reg = registration(pipeline_id)
        raw = raw or {}
        ignored = sorted(set(raw) - set(HealingSetupRequest.model_fields))
        if ignored:  # an identity, a time or a list of missing items in the body is never used
            _log.warning("healing_setup_request_body_fields_ignored",
                         extra={"fields": ignored, "principal": principal.principal_id})
        try:
            body = HealingSetupRequest.model_validate({k: v for k, v in raw.items() if k not in ignored})
        except ValidationError as exc:
            raise RequestValidationError(exc.errors()) from exc
        refusal = setup_limiter.refusal(principal.principal_id, reg.pipeline_id)
        if refusal is not None:
            raise HTTPException(429, refusal)
        missing = missing_for_healing(c.settings, reg, c.store.is_halted(), c.connections.view)
        note, when = clean_note(body.note), c.clock()
        c.notifier.send(healing_setup_notification(reg.pipeline_id, principal.principal_id, when, missing, note,
                                                   c.ui_base_url))
        c.audit.record(incident_id=f"pipeline:{reg.pipeline_id}", actor=principal.audit_actor,
                       event_type=AuditEventType.HEALING_SETUP_REQUESTED,
                       payload={"by": principal.principal_id, "pipeline_id": reg.pipeline_id, "missing": missing,
                                "note": note})
        return {"pipeline_id": reg.pipeline_id, "requested_by": principal.principal_id, "missing": missing,
                "note": "Sent to the configured channel. Nothing was changed: an ADMIN sets up healing in Register "
                        "Pipeline, and the operator sets the server's mode and switch."}

    @app.get("/limits")
    def limits(principal: Principal = reader) -> dict[str, Any]:
        """SPEC Part P: every limit, timeout and lifetime in effect, from a fixed list. Read-only; no setting name,
        secret, credential or reference is shown."""
        return limits_payload(c.settings, c.env, c.login)

    @app.get("/pipelines/{pipeline_id}/healing-checklist")
    def healing_checklist_view(pipeline_id: str, principal: Principal = reader) -> dict[str, Any]:
        """SPEC Part P: what healing needs for this pipeline, each item done, missing or waiting, with who does it.
        Read-only, and the same computation as the healing setup request (Part Q). It never makes a plan
        executable: approval, policy and the live re-check still decide (L5-L7)."""
        reg = registration(pipeline_id)
        items = healing_checklist(c.settings, reg, c.store.is_halted(), c.connections.view)
        now, ttl = c.clock(), c.settings.idempotency_declaration_days
        declarations = {d.task_id: declaration_view(d, reg.policy_for(d.task_id), now=now, ttl_days=ttl)
                        for d in c.store.declarations_for(reg.pipeline_id)}
        return {"pipeline_id": reg.pipeline_id, "items": items, "tasks": task_checklist(reg, declarations),
                "complete": all(item["state"] == "done" for item in items), "note": CHECKLIST_NOTE}

    def pipeline_view(reg: PipelineRegistration) -> dict[str, Any]:
        """The registration plus each owner idempotency declaration as the Pipelines page shows it (SPEC F1)."""
        now, ttl = c.clock(), c.settings.idempotency_declaration_days
        views = {d.task_id: declaration_view(d, reg.policy_for(d.task_id), now=now, ttl_days=ttl)
                 for d in c.store.declarations_for(reg.pipeline_id)}
        checks = [check_declaration_view(d, reg.task_policies.get(d.task_id), now=now,
                                         ttl_days=c.settings.check_declaration_days)
                  for d in c.store.check_declarations_for(reg.pipeline_id)]
        answers = {task: (a.model_dump() if (a := answers_from_policy(policy)) is not None else None)
                   for task, policy in reg.task_policies.items()}  # None: the four questions cannot express it
        return {**reg.model_dump(mode="json"), "idempotency_declarations": views, "check_declarations": checks,
                "policy_answers": answers}  # read-only; POST /pipelines/register takes task_answers

    @app.get("/approver-candidates")
    def approver_candidates(principal: Principal = engineer) -> dict[str, list[str]]:
        """Who may be listed in approver_ids now (SPEC L5): enabled HUMAN principals holding APPROVER. Ids only,
        for Register Pipeline's picker; registration and approval still check every listed id themselves."""
        try:
            return {"approver_ids": c.auth.approver_candidates()}
        except AuthProviderUnavailableError as exc:
            raise HTTPException(503, "authentication provider unavailable") from exc

    @app.get("/pipelines")
    def list_pipelines(principal: Principal = reader) -> list[dict[str, Any]]:
        return [pipeline_view(p) for p in c.repo.list_pipelines()]

    @app.get("/pipelines/{pipeline_id}")
    def get_pipeline(pipeline_id: str, principal: Principal = reader) -> dict[str, Any]:
        return pipeline_view(registration(pipeline_id))

    def declaration_response(reg: PipelineRegistration, declaration: IdempotencyDeclaration) -> dict[str, Any]:
        return {"pipeline_id": reg.pipeline_id, "task_id": declaration.task_id,
                **declaration_view(declaration, reg.policy_for(declaration.task_id), now=c.clock(),
                                   ttl_days=c.settings.idempotency_declaration_days)}

    def check_response(reg: PipelineRegistration, declaration: CheckTaskDeclaration) -> dict[str, Any]:
        return {"pipeline_id": reg.pipeline_id,
                **check_declaration_view(declaration, reg.task_policies.get(declaration.task_id), now=c.clock(),
                                         ttl_days=c.settings.check_declaration_days)}

    @app.post("/pipelines/{pipeline_id}/tasks/{task_id}/check-declaration", status_code=201)
    def declare_check_task(pipeline_id: str, task_id: str, raw: dict[str, Any] = Body(...),
                           principal: Principal = human_engineer) -> dict[str, Any]:
        reg = registration(pipeline_id)
        ignored = sorted(set(raw) - set(CheckDeclarationRequest.model_fields))
        if ignored:  # identity or time in a body is never used (SPEC L9a, as F1 and L5)
            _log.warning("check_declaration_body_fields_ignored",
                         extra={"fields": ignored, "principal": principal.principal_id})
        try:
            body = CheckDeclarationRequest.model_validate(raw)
        except ValidationError as exc:
            raise RequestValidationError(exc.errors()) from exc
        with c.lock:
            declaration = orchestrator_for(reg).declare_check_task(
                pipeline_id, task_id, reg, principal, covered_task_ids=body.covered_task_ids,
                checks_covered_data=body.checks_covered_data, writes_nothing=body.writes_nothing,
                fails_when_check_fails=body.fails_when_check_fails)
        return check_response(reg, declaration)

    @app.post("/pipelines/{pipeline_id}/tasks/{task_id}/check-declaration/reconfirm")
    def reconfirm_check_task(pipeline_id: str, task_id: str, principal: Principal = human_engineer) -> dict[str, Any]:
        reg = registration(pipeline_id)
        with c.lock:
            declaration = orchestrator_for(reg).reconfirm_check_task(pipeline_id, task_id, reg, principal)
        return check_response(reg, declaration)

    @app.post("/pipelines/{pipeline_id}/tasks/{task_id}/check-declaration/revoke")
    def revoke_check_task(pipeline_id: str, task_id: str, body: ReasonRequest,
                          principal: Principal = human_engineer) -> dict[str, Any]:
        reg = registration(pipeline_id)
        with c.lock:
            declaration = orchestrator_for(reg).revoke_check_task(pipeline_id, task_id, principal, body.reason)
        return check_response(reg, declaration)

    @app.post("/pipelines/{pipeline_id}/tasks/{task_id}/idempotency-declaration", status_code=201)
    def declare_idempotency(pipeline_id: str, task_id: str, raw: dict[str, Any] = Body(...),
                            principal: Principal = human_engineer) -> dict[str, Any]:
        reg = registration(pipeline_id)
        ignored = sorted(set(raw) - set(DeclarationRequest.model_fields))
        if ignored:  # identity or time in a body is never used (SPEC F1, as for approvals in L5)
            _log.warning("declaration_body_fields_ignored", extra={"fields": ignored, "principal": principal.principal_id})
        try:
            body = DeclarationRequest.model_validate(raw)
        except ValidationError as exc:
            raise RequestValidationError(exc.errors()) from exc
        with c.lock:
            declaration = orchestrator_for(reg).declare_idempotency(
                pipeline_id, task_id, reg, principal, same_final_state=body.same_final_state,
                no_external_side_effects=body.no_external_side_effects)
        return declaration_response(reg, declaration)

    @app.post("/pipelines/{pipeline_id}/tasks/{task_id}/idempotency-declaration/reconfirm")
    def reconfirm_idempotency(pipeline_id: str, task_id: str, principal: Principal = human_engineer) -> dict[str, Any]:
        reg = registration(pipeline_id)
        with c.lock:
            declaration = orchestrator_for(reg).reconfirm_idempotency(pipeline_id, task_id, reg, principal)
        return declaration_response(reg, declaration)

    @app.post("/pipelines/{pipeline_id}/tasks/{task_id}/idempotency-declaration/revoke")
    def revoke_idempotency(pipeline_id: str, task_id: str, body: ReasonRequest,
                           principal: Principal = human_engineer) -> dict[str, Any]:
        reg = registration(pipeline_id)
        with c.lock:
            declaration = orchestrator_for(reg).revoke_idempotency(pipeline_id, task_id, principal, body.reason)
        return declaration_response(reg, declaration)

    @app.get("/capabilities/{pipeline_id}")
    def capabilities(pipeline_id: str, principal: Principal = reader) -> dict[str, Any]:
        reg = registration(pipeline_id)
        orch = orchestrator_for(reg)
        adapter = orch.adapter
        actions = sorted(a.value for a in orch.action_capabilities)
        return {"pipeline_id": pipeline_id, "platform": reg.platform,
                "read_capabilities": sorted(r.value for r in adapter.read_capabilities()),
                "tools": {k: v.value for k, v in tool_availability(adapter.read_capabilities()).items()},
                "action_capabilities": actions,
                "healing": "AVAILABLE" if actions else "NOT_APPLICABLE",
                "demo": adapter.is_demo}

    # ------------------------------------------------------------------ triage / reports / feedback

    @app.post("/triage", status_code=201)
    def triage(body: TriageRequest, principal: Principal = engineer) -> dict[str, Any]:
        reg = registration(body.pipeline_id)
        if (body.failure is None) == (body.airflow_ref is None):
            raise HTTPException(422, "send exactly one of 'failure' or 'airflow_ref'")
        if body.airflow_ref is None:
            return intake(reg, body.failure or {}, body.manual_evidence, source=f"api:{principal.principal_id}",
                          retriage=True)
        ref = body.airflow_ref
        try:
            failure = orchestrator_for(reg).adapter.failure_payload(reg.pipeline_id, ref.dag_run_id, ref.task_id)
        except AdapterError as exc:
            raise HTTPException(409, f"cannot diagnose: {exc}") from exc
        result = intake(reg, failure, [], source=f"diagnose:{principal.principal_id}", retriage=True)
        c.audit.record(incident_id=result["incident_id"] or f"pipeline:{reg.pipeline_id}", actor=principal.audit_actor,
                       event_type=AuditEventType.DIAGNOSE_REQUESTED,
                       payload={"dag_run_id": ref.dag_run_id, "task_id": ref.task_id,
                                "deduplicated": result.get("deduplicated"), "read_only": True})
        return result

    @app.get("/triage/{incident_id}")
    def get_triage(incident_id: str, principal: Principal = reader) -> dict[str, Any]:
        report = c.repo.latest_report(incident_id)
        if report is None:
            raise HTTPException(404, f"no report for incident {incident_id}")
        return live_report(report)

    @app.get("/reports")
    def reports(pipeline_id: str | None = None, principal: Principal = reader) -> list[dict[str, Any]]:
        out = []
        for report in c.repo.latest_reports():
            if pipeline_id and report.pipeline_id != pipeline_id:
                continue
            live = live_report(report)
            row = {k: live[k] for k in (
                "incident_id", "pipeline_id", "task_id", "execution_id", "platform", "failure_category",
                "confidence", "remediation_class", "remediation_confidence", "rerun_safety", "incident_state",
                "status", "llm_mode", "created_at", "approval_status", "healing_status", "verification_status",
                "feedback_status")}
            card = c.cards.latest(report.incident_id)  # the Solution card's headline, as the card shows it (Reports)
            out.append({**row, "dry_run_complete": dry_run_complete_for(report.incident_id),
                        "headline": card.headline if card is not None else None})
        return out

    @app.get("/incidents/{incident_id}/similar")
    def similar(incident_id: str, principal: Principal = reader) -> dict[str, Any]:
        """Past incidents that look alike, for the engineer's reference. Never used as evidence."""
        report = c.repo.latest_report(incident_id)
        if report is None:
            raise HTTPException(404, f"no report for incident {incident_id}")
        reports = [{**r, "dry_run_complete": dry_run_complete_for(r["incident_id"])} for r in all_live_reports()]
        matches = similar_incidents(live_report(report), reports)
        return {"incident_id": incident_id, "similar": [m.model_dump(mode="json") for m in matches],
                "note": "Reference only: past incidents are not evidence for this diagnosis."}

    @app.get("/evaluation/feedback")
    def evaluation_feedback(principal: Principal = reader) -> dict[str, Any]:
        """Diagnostic accuracy measured from engineer feedback on real incidents, split by llm_mode."""
        return feedback_accuracy(all_live_reports()).model_dump(mode="json")

    @app.get("/incidents/{incident_id}/reports")
    def incident_reports(incident_id: str, principal: Principal = reader) -> list[dict[str, Any]]:
        return [r.model_dump(mode="json") for r in c.repo.reports(incident_id)]

    @app.post("/feedback", status_code=201)
    def feedback(body: FeedbackRequest, principal: Principal = human_engineer) -> dict[str, Any]:
        if c.repo.latest_report(body.incident_id) is None:
            raise HTTPException(404, f"no report for incident {body.incident_id}")
        c.repo.add_feedback(body.incident_id, principal.principal_id, body.model_dump(exclude={"incident_id"}))
        c.repo.update_latest_report(body.incident_id, feedback_status=body.feedback_status,
                                    actual_root_cause=body.actual_root_cause, human_note=body.human_note)
        return {"incident_id": body.incident_id, "feedback": c.repo.feedback(body.incident_id)}

    # ------------------------------------------------------------------ webhook

    @app.post("/webhooks/failure", status_code=202)
    async def webhook(request: Request) -> JSONResponse:
        raw = await request.body()
        verdict = verify_webhook(raw, request.headers.get(SIGNATURE_HEADER), c.env.get("WEBHOOK_SECRET"),
                                 c.settings.demo_mode)
        if not verdict.accepted:
            return JSONResponse({"detail": f"webhook rejected: {verdict.reason}"}, status_code=401)
        try:
            payload = json.loads(raw or b"{}")
        except ValueError:
            return JSONResponse({"detail": "body is not JSON"}, status_code=422)
        if not isinstance(payload, dict):
            return JSONResponse({"detail": "body must be a JSON object"}, status_code=422)
        pipeline_id = str(payload.get("pipeline_id") or payload.get("dag_id") or "")
        reg = c.repo.get_pipeline(pipeline_id)
        if reg is None:
            return JSONResponse({"detail": f"pipeline {pipeline_id!r} is not registered"}, status_code=404)
        failure = {k: v for k, v in payload.items() if k != "pipeline_id"} if reg.platform != "generic" else payload
        try:
            result = intake(reg, failure, [], source="webhook")
        except HTTPException as exc:
            return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
        result["signed"] = verdict.signed
        if not verdict.signed:
            result["warning"] = verdict.reason
        return JSONResponse(result, status_code=202)

    # ------------------------------------------------------------------ remediation / approvals

    def execute_in_background(remediation_id: str, incident_id: str) -> None:
        with c.lock:
            try:
                c.orchestrator_for_incident(incident_id).execute(remediation_id)
            except Exception as exc:  # the executor already failed closed; never crash the server
                _log.error("background_execution_error", extra={"remediation_id": remediation_id,
                                                                "error": type(exc).__name__})

    @app.get("/incidents/{incident_id}/remediation")
    def incident_remediation(incident_id: str, principal: Principal = reader) -> dict[str, Any]:
        record = c.store.get_incident(incident_id)
        plans = sorted(c.store.plans_for_incident(incident_id), key=lambda p: p.investigation_cycle, reverse=True)
        views = []
        for p in plans:
            view = plan_view(p)
            pending = p.approval_status is ApprovalStatus.PENDING and p.execution_status is ExecutionStatus.NOT_EXECUTED
            view["approval_blocked_by"] = blocking_reasons(record, p, pending=True) if pending else []
            views.append(view)
        return {"incident_id": incident_id, "incident_state": record.state.value, "plans": views}

    @app.get("/incidents/{incident_id}/evidence-view")
    def evidence_view(incident_id: str, principal: Principal = reader) -> dict[str, Any]:
        """The Evidence Explorer (display only): each item grouped by the question it answers, its trust, what was
        excluded or could not be checked, and what happened after the fix. Integrity is checked on the stored items."""
        record = c.store.get_incident(incident_id)
        report = c.repo.latest_report(incident_id)
        if report is None:
            raise HTTPException(404, f"no report for incident {incident_id}")
        integrity = check_integrity(record.evidence, recorded_digests(c.audit.events(incident_id)))
        view = build_evidence_view(report=report, evidence=record.evidence, integrity=integrity,
                                   plans=c.store.plans_for_incident(incident_id), card=c.cards.latest(incident_id),
                                   state=record.state, supersedes=record.supersedes,
                                   superseded_by=record.superseded_by)
        return view.model_dump(mode="json")

    @app.get("/remediation/{remediation_id}")
    def get_remediation(remediation_id: str, principal: Principal = reader) -> dict[str, Any]:
        return plan_view(c.store.get_plan(remediation_id))

    @app.post("/remediation/{remediation_id}/approve")
    def approve(remediation_id: str, background: BackgroundTasks, body: dict[str, Any] = Body(...),
                principal: Principal = any_principal) -> dict[str, Any]:
        plan = c.store.get_plan(remediation_id)
        with c.lock:
            outcome = c.orchestrator_for_incident(plan.incident_id).approve(remediation_id, principal, body,
                                                                            execute=False)
        if outcome.approval and outcome.approval.complete:
            background.add_task(execute_in_background, remediation_id, plan.incident_id)
        approval = outcome.approval
        return {"remediation_id": remediation_id, "complete": bool(approval and approval.complete),
                "approvals": approval.approvals if approval else 0, "required": approval.required if approval else 1,
                "decided_by": approval.record.decided_by if approval and approval.record else None,
                "server_plan_hash": approval.record.plan_hash if approval and approval.record else None,
                "execution": "scheduled" if approval and approval.complete else "awaiting further approvals",
                "not_counted": [] if approval and approval.complete else
                c.orchestrator_for_incident(plan.incident_id).approvals.uncounted_approvals(c.store.get_plan(remediation_id))}

    @app.post("/remediation/{remediation_id}/reject")
    def reject(remediation_id: str, body: dict[str, Any] = Body(...),
               principal: Principal = any_principal) -> dict[str, Any]:
        try:
            reason = ReasonRequest.model_validate({"reason": body.get("reason", "")}).reason
        except ValidationError as exc:
            raise HTTPException(422, "a rejection reason is required") from exc
        plan = c.store.get_plan(remediation_id)
        with c.lock:
            state = c.orchestrator_for_incident(plan.incident_id).reject(remediation_id, principal, reason, body)
        return {"remediation_id": remediation_id, "incident_state": state.value}

    @app.post("/remediation/{remediation_id}/cancel")
    def cancel(remediation_id: str, body: ReasonRequest, principal: Principal = any_principal) -> dict[str, Any]:
        plan = c.store.get_plan(remediation_id)
        with c.lock:
            state = c.orchestrator_for_incident(plan.incident_id).cancel(remediation_id, principal, body.reason)
        return {"remediation_id": remediation_id, "incident_state": state.value}

    @app.get("/remediation/{remediation_id}/verification")
    def verification(remediation_id: str, principal: Principal = reader) -> dict[str, Any]:
        plan = c.store.get_plan(remediation_id)
        return {"remediation_id": remediation_id, "verification_status": plan.verification_status.value,
                "verification_depth": plan.verification_depth.value, "verification_result": plan.verification_result,
                "execution_status": plan.execution_status.value, "executed": plan.executed,
                "caveat": "State-only verification: success does not prove the data is correct."}

    @app.get("/approvals/pending")
    def pending(principal: Principal = reader) -> list[dict[str, Any]]:
        out = []
        for plan in c.store.all_plans():
            if (plan.remediation_class is RemediationClass.AUTOMATABLE and plan.approval_status is ApprovalStatus.PENDING
                    and plan.execution_status is ExecutionStatus.NOT_EXECUTED):
                reg = c.store.effective_registration(c.store.get_incident(plan.incident_id))
                view = plan_view(plan)
                view["caller_may_approve"] = approve_refusal(principal, plan) is None
                view["caller_may_reject"] = (c.orchestrator_for_incident(plan.incident_id).approvals
                                             .reject_refusal(principal, plan) is None)
                out.append(view)
        return out

    # ------------------------------------------------------------------ manual fix loop

    @app.post("/incidents/{incident_id}/fix-applied")
    def fix_applied(incident_id: str, body: NoteRequest, principal: Principal = human_engineer) -> dict[str, Any]:
        with c.lock:
            outcome = c.orchestrator_for_incident(incident_id).fix_applied(incident_id, principal, body.note)
        return recheck_view(incident_id, outcome)

    def recheck_view(incident_id: str, outcome) -> dict[str, Any]:
        result = outcome.reinvestigation
        return {"incident_id": incident_id, "incident_state": outcome.incident_state.value,
                "check": outcome.check.model_dump(mode="json"),
                "report": live_report(result.report) if result else None,
                "plan_id": result.plan.remediation_id if result and result.plan else None}

    @app.post("/incidents/{incident_id}/recheck")
    def recheck(incident_id: str, principal: Principal = human_engineer) -> dict[str, Any]:
        with c.lock:
            outcome = c.orchestrator_for_incident(incident_id).recheck(incident_id, principal)
        return recheck_view(incident_id, outcome)

    @app.post("/remediation/{remediation_id}/request-approval")
    def request_approval(remediation_id: str, principal: Principal = any_principal) -> dict[str, Any]:
        plan = c.store.get_plan(remediation_id)
        with c.lock:
            approvers = c.orchestrator_for_incident(plan.incident_id).request_approval(remediation_id, principal)
        return {"remediation_id": remediation_id, "notified": approvers, "approved": False}

    @app.get("/incidents/{incident_id}/solution")
    def solution(incident_id: str, principal: Principal = reader) -> dict[str, Any]:
        """The Solution card, with the primary action derived from the live state and the caller's rights."""
        record = c.store.get_incident(incident_id)
        card = c.cards.latest(incident_id)
        if card is None:
            raise HTTPException(404, f"no solution card for incident {incident_id}")
        plan = c.store.get_plan(card.remediation_id) if card.remediation_id else None
        action = primary_action_for(card.fix_type, record.state, incident_id, plan)
        refusal = approve_refusal(principal, plan) if plan is not None else "no plan to approve"
        may_approve = refusal is None  # the same rule the approve endpoint, policy and the live re-check apply
        pending = (plan is not None and plan.approval_status is ApprovalStatus.PENDING
                   and plan.execution_status is ExecutionStatus.NOT_EXECUTED)
        if action is not None and action.label == "Accept & fix" and not may_approve:
            action = action.model_copy(update={"label": "Request approval",
                                               "endpoint": f"/remediation/{plan.remediation_id}/request-approval"})
        healing_off = blocking_reasons(record, plan, pending=pending)
        links, links_note = airflow_links(record, card)
        try:  # SPEC Part N: offered exactly when an explicit re-triage would open a new incident (read-only)
            can_again, again_note = c.orchestrator_for_incident(incident_id).retriage_check(incident_id)
        except Exception:  # noqa: BLE001 - e.g. its connection was deleted: nothing to diagnose against
            can_again, again_note = False, ""
        latest = c.repo.latest_report(incident_id)
        not_set_up = (record.state is IncidentState.MANUAL_FIX_REQUIRED and latest is not None
                      and HEALING_NOT_SET_UP in latest.limitations)
        return {"card": card.model_copy(update={"primary_action": action}).model_dump(mode="json"),
                "can_diagnose_again": can_again, "diagnose_again_note": again_note,
                "connection_deleted": c.connection_deleted(incident_id),
                "healing_not_set_up": not_set_up,
                "incident_state": record.state.value, "caller_may_approve": bool(may_approve),
                "approve_refusal": refusal if plan is not None else None,
                "plan": plan_view(plan) if plan is not None and pending else None,
                "dry_run": c.settings.healing_execution_mode.value == "DRY_RUN",
                "healing_off_reasons": healing_off,
                "airflow_links": [link.model_dump() for link in links], "airflow_links_note": links_note}

    def approve_refusal(principal: Principal, plan: RemediationPlan) -> str | None:
        """Why this caller may not approve the plan (SPEC L5), or None; e.g. added as an approver after the
        diagnosis. Display only: the approve endpoint decides."""
        try:
            return c.orchestrator_for_incident(plan.incident_id).approvals.approval_refusal(principal, plan)
        except Exception:  # noqa: BLE001 - shown as not allowed; the endpoint decides and fails closed
            return "approval cannot be checked now"

    def blocking_reasons(record, plan, *, pending: bool) -> list[str]:
        """The same reasons the approve endpoint refuses on (SPEC L5, I22), shown so nobody is asked to approve a plan
        that would be blocked (Decision 5)."""
        try:  # SPEC B5: the plan's own connection's write access (LIVE)
            write_access = c.orchestrator_for_incident(record.incident_id).write_access
        except Exception:  # noqa: BLE001 - an unbuildable connection: the reasons say no write access
            write_access = None
        return approval_blocking_reasons(c.settings, c.store, record, plan if pending else None, write_access)

    def airflow_links(record, card: SolutionCard) -> tuple[list[PlatformLink], str | None]:
        """Phase 2.4: pages in the person's own Airflow that help with this incident. Built by code from the
        incident's identifiers; the server never fetches them."""
        if c.connection_deleted(record.incident_id):  # SPEC Part X: no Airflow left to link to
            return [], "The incident's Airflow connection was deleted, so there are no links into Airflow."
        target = c.airflow_web_target(record.registration)
        if target is None:
            if record.registration.platform == "airflow":
                return [], f"{FAKE_AIRFLOW_LABEL} has no web UI, so there are no links into Airflow."
            return [], None
        report = c.repo.latest_report(record.incident_id)
        event = record.event
        map_index = event.metadata.get("map_index")
        return airflow_ui_links(
            target[0], target[1], fix_type=card.fix_type,
            signals={e.normalized_signal for e in (report.evidence if report else []) if e.normalized_signal},
            category=report.failure_category.value if report else "", dag_id=event.pipeline_id,
            dag_run_id=event.platform_run_id or event.execution_id, task_id=event.task_id,
            map_index=map_index if isinstance(map_index, int) else None), None

    @app.get("/incidents/{incident_id}/progress")
    def progress(incident_id: str, principal: Principal = reader) -> dict[str, Any]:
        record = c.store.get_incident(incident_id)
        plans = c.store.plans_for_incident(incident_id)
        plan = max(plans, key=lambda p: (p.investigation_cycle, p.plan_version)) if plans else None
        return build_progress(incident_id, record.state, c.audit_store.for_incident(incident_id),
                              plan).model_dump(mode="json")

    @app.post("/incidents/{incident_id}/manual-close")
    def manual_close(incident_id: str, body: NoteRequest, principal: Principal = human_engineer) -> dict[str, Any]:
        with c.lock:
            state = c.close_incident(incident_id, principal, body.note)
        return {"incident_id": incident_id, "incident_state": state.value}

    @app.get("/incidents")
    def incidents(principal: Principal = reader) -> list[dict[str, Any]]:
        return [{"incident_id": r.incident_id, "pipeline_id": r.event.pipeline_id, "task_id": r.event.task_id,
                 "execution_id": r.event.execution_id, "platform": r.registration.platform,
                 "state": r.state.value, "investigation_cycle": r.investigation_cycle,
                 "category": r.category.value if r.category else None,
                 "dry_run_complete": dry_run_complete(r)} for r in c.store.list_incidents()]

    # ------------------------------------------------------------------ audit

    @app.get("/incidents/{incident_id}/audit")
    def incident_audit(incident_id: str, principal: Principal = reader) -> dict[str, Any]:
        events = c.audit_store.for_incident(incident_id)
        if not events:
            raise HTTPException(404, f"no audit events for {incident_id}")
        return {"incident_id": incident_id, "events": [e.model_dump(mode="json") for e in events]}

    @app.get("/audit/verify")
    def audit_verify(principal: Principal = reader) -> dict[str, Any]:
        return verify_audit_chain(c.audit_store.all()).model_dump()

    # ------------------------------------------------------------------ connect Airflow (Phase 7)

    @app.get("/platforms")
    def list_platforms(principal: Principal = reader) -> list[dict[str, Any]]:
        """SPEC Z3.2: the platforms this build can connect to (read-only)."""
        return platforms()

    @app.post("/platform-connections", status_code=201)
    def create_connection(body: ConnectionRequest, principal: Principal = engineer) -> dict[str, Any]:
        creds = body.model_dump(include={"username", "password", "token"})
        with c.lock:
            view, check = c.connections.create(name=body.name, base_url=body.base_url, api_version=body.api_version,
                                               environment=body.environment, credentials=creds, principal=principal,
                                               web_url=body.web_url, platform=body.platform)
        if c.auto_registrar is not None:  # SPEC Z11.1: register its DAGs (answers unknown, healing off), in the background
            c.auto_registrar.request(view.connection_id)
        return {**view.model_dump(mode="json"), "read_check": check}

    @app.post("/airflow-connections", status_code=201)
    def create_airflow_connection(body: ConnectionRequest, principal: Principal = engineer) -> dict[str, Any]:
        """Kept for one release (SPEC Z3.2): POST /platform-connections with platform airflow."""
        if body.platform != "airflow":
            raise HTTPException(422, "/airflow-connections creates Airflow connections only: use "
                                     "POST /platform-connections")
        return create_connection(body, principal)

    @app.get("/monitoring")
    def monitoring(principal: Principal = reader) -> dict[str, Any]:
        """SPEC Z11.2: whether the read-only poller and automatic registration run, and each connection's last sweep
        (counts and a fixed-text reason only). Changes nothing."""
        s = c.settings
        poller = c.poller
        return {"poller": {"enabled": s.poller_enabled, "running": poller is not None,
                           "interval_seconds": s.poll_interval_seconds, "lookback_hours": s.poll_lookback_hours,
                           "max_new_runs": s.poll_max_new_runs,
                           "connections": dict(poller.status) if poller is not None else {}},
                "auto_register": {"enabled": s.auto_register_pipelines, "running": c.auto_registrar is not None,
                                  "interval_minutes": s.auto_register_minutes}}

    @app.put("/airflow-connections/{connection_id}/web-url")
    def set_web_url(connection_id: str, body: WebUrlRequest, principal: Principal = human_admin) -> dict[str, Any]:
        """Links only: the server never fetches this address."""
        with c.lock:
            return c.connections.set_web_url(connection_id, body.web_url, principal).model_dump(mode="json")

    @app.put("/airflow-connections/{connection_id}/llm-consent")
    def set_llm_consent(connection_id: str, raw: dict[str, Any] | None = Body(None),
                        principal: Principal = human_admin) -> dict[str, Any]:
        """SPEC B3: may this connection's incidents be sent to an LLM. Read before every request, so turning it off
        stops later requests at once; reports already made are not changed."""
        raw = raw or {}
        ignored = sorted(set(raw) - set(LLMConsentRequest.model_fields))
        if ignored:  # who changed it comes only from the auth layer
            _log.warning("llm_consent_request_fields_ignored",
                         extra={"fields": ignored, "principal": principal.principal_id})
        try:
            body = LLMConsentRequest.model_validate({k: v for k, v in raw.items() if k not in ignored})
        except ValidationError as exc:
            raise RequestValidationError(exc.errors()) from exc
        with c.lock:
            view = c.connections.set_llm_consent(connection_id, body.llm_consent, principal)
        note = ("AI may now be used for this connection's next diagnoses." if body.llm_consent else
                "Nothing more from this connection is sent to an AI. What was sent before cannot be recalled from "
                "the provider; reports already made are not changed.")
        return {**view.model_dump(mode="json"), "note": note}

    @app.get("/platform-connections")
    def list_connections(platform: str | None = Query(None, max_length=32),
                         principal: Principal = reader) -> list[dict[str, Any]]:
        return [v.model_dump(mode="json") for v in c.connections.views() if platform in (None, v.platform)]

    @app.get("/airflow-connections")
    def list_airflow_connections(principal: Principal = reader) -> list[dict[str, Any]]:
        """Kept for one release (SPEC Z3.2): GET /platform-connections?platform=airflow."""
        return list_connections("airflow", principal)

    @app.post("/airflow-connections/{connection_id}/test")
    def test_connection(connection_id: str, principal: Principal = engineer) -> dict[str, Any]:
        return c.connections.test(connection_id, principal)

    @app.put("/airflow-connections/{connection_id}/write-credentials")
    def set_write_credentials(connection_id: str, body: Credentials, principal: Principal = human_admin) -> dict[str, Any]:
        with c.lock:
            view, check = c.connections.set_write_credentials(connection_id, body.model_dump(), principal)
        return {**view.model_dump(mode="json"), "write_check": check.model_dump(),
                "note": "Write credentials stored. Healing still needs HEALING_ENABLED, the pipeline's healing switch "
                        "(HUMAN ADMIN) and an approval for every plan."}

    @app.delete("/airflow-connections/{connection_id}/write-credentials")
    def remove_write_credentials(connection_id: str, principal: Principal = human_admin) -> dict[str, Any]:
        """SPEC B4: a new credential version; every unexecuted plan of the connection's pipelines is BLOCKED."""
        with c.lock:
            return c.connections.remove_write_credentials(connection_id, principal).model_dump(mode="json")

    @app.delete("/airflow-connections/{connection_id}")
    def delete_connection(connection_id: str, principal: Principal = human_admin) -> dict[str, Any]:
        """SPEC Part X: wipes the credentials, unregisters the connection's pipelines and BLOCKS their unexecuted
        plans; refused (409) while one of their recoveries is in flight. The incidents keep their history."""
        with c.lock:
            return c.connections.delete(connection_id, principal)

    @app.put("/airflow-connections/{connection_id}/read-credentials")
    def set_read_credentials(connection_id: str, body: Credentials, principal: Principal = engineer) -> dict[str, Any]:
        """SPEC B4: credentials only (the base URL and API version never change: another Airflow is a new
        connection). A new credential version; every unexecuted plan of the connection's pipelines is BLOCKED."""
        with c.lock:
            view, check = c.connections.set_read_credentials(connection_id, body.model_dump(), principal)
        return {**view.model_dump(mode="json"), "read_check": check}

    @app.post("/airflow-connections/{connection_id}/test-write")
    def test_write_access(connection_id: str, principal: Principal = human_admin) -> dict[str, Any]:
        """SPEC B4: in LIVE, one dry-run clear preview as the write user (nothing changes); in DRY_RUN, not sent."""
        with c.lock:
            return c.connections.test_write_access(connection_id, principal).model_dump()

    @app.get("/airflow-connections/{connection_id}/dags")
    def connection_dags(connection_id: str, limit: int = Query(20, ge=1, le=50), offset: int = Query(0, ge=0),
                        refresh: bool = False, principal: Principal = reader) -> dict[str, Any]:
        """One page of the DAGs the read account can see (cached for a minute; refresh=true reads Airflow again)."""
        try:
            listing = c.connections.dags(connection_id, limit=limit, offset=offset, refresh=refresh)
        except AdapterError as exc:
            raise HTTPException(502, "Airflow could not be read: " + plain_read_failure(
                exc, "dags", c.connections.view(connection_id).api_version) + ".") from exc
        return {"connection": c.connections.view(connection_id).model_dump(mode="json"), **listing,
                "questions": QUESTION_HELP, "marker_tip": MARKER_TIP}

    @app.post("/airflow-connections/{connection_id}/pipelines", status_code=201)
    def onboard_pipeline(connection_id: str, body: OnboardRequest, principal: Principal = engineer) -> dict[str, Any]:
        view = c.connections.view(connection_id)
        try:
            dag = c.connections.runtime(connection_id).adapter.pipeline(body.pipeline_id)  # that DAG only
        except AdapterError as exc:
            raise HTTPException(502, "Airflow could not be read: " + plain_read_failure(
                exc, "dags", c.connections.view(connection_id).api_version) + ".") from exc
        if dag is None:
            raise HTTPException(404, f"DAG {body.pipeline_id} is not visible through this connection")
        try:
            reg = registration_from_answers(pipeline_id=body.pipeline_id, platform=view.platform,
                                            environment=body.environment or view.environment,
                                            connection_id=connection_id, task_ids=dag["task_ids"],
                                            answers=body.answers, pipeline_name=body.pipeline_name)
        except (OnboardingError, ValidationError) as exc:
            raise HTTPException(422, str(exc)) from exc
        operators = dag.get("task_operators") or {}  # SPEC Z11.3: from the same read; never from the body
        with c.lock:  # the automatic registration saves under the same lock (SPEC Z11.1)
            return _save_onboarding(connection_id, body, reg, operators, principal)

    def _save_onboarding(connection_id: str, body: OnboardRequest, reg: Any, operators: dict[str, str | None],
                         principal: Principal) -> dict[str, Any]:
        existing = c.repo.get_pipeline(body.pipeline_id)
        suggested_saved = {}
        for task in task_defaults(existing if existing is not None and existing.connection_id == connection_id
                                  else None, {t: operators.get(t) for t in body.answers}):
            chosen = body.answers[task["task_id"]].model_dump()
            fields = [f for f in task["suggested"] if chosen[f] == task["answers"][f]]
            if fields:
                suggested_saved[task["task_id"]] = fields
        if existing is not None and existing.connection_id and existing.connection_id != connection_id:
            # SPEC A8: a pipeline belongs to the connection it was imported from; another Airflow with the same
            # DAG id (staging and production often share them) never takes it over
            raise HTTPException(409, f"pipeline {body.pipeline_id} belongs to another connection "
                                     f"({existing.connection_id}); nothing was changed")
        if existing is not None:  # keep who may approve, what is allowed and the declared upstream dependencies;
            # healing is switched off again
            reg = reg.model_copy(update={"approver_ids": existing.approver_ids,
                                         "allowed_actions": existing.allowed_actions,
                                         "upstream_dependencies": existing.upstream_dependencies})
        c.repo.save_pipeline(reg, principal.principal_id)
        with c.lock:  # SPEC F1: a digested policy change voids plans resting on that task's declaration
            c.connections.runtime(connection_id).orchestrator.registration_changed(existing, reg, principal)
        c.audit.record(incident_id=f"pipeline:{reg.pipeline_id}", actor=principal.audit_actor,
                       event_type=AuditEventType.PIPELINE_REGISTERED,
                       payload={"healing_enabled": False, "connection_id": connection_id, "onboarding": True,
                                "unknown_answers": sorted(t for t, a in body.answers.items()
                                                          if "dont_know" in a.model_dump().values()),
                                "answers_matching_suggestion": suggested_saved})
        return {"pipeline_id": reg.pipeline_id, "healing_enabled": False, "connection_id": connection_id,
                "registration": reg.model_dump(mode="json")}

    @app.get("/airflow-connections/{connection_id}/failed-runs")
    def failed_runs(connection_id: str, limit: int = Query(20, ge=1, le=50), offset: int = Query(0, ge=0, le=10_000),
                    principal: Principal = reader) -> dict[str, Any]:
        c.connections.view(connection_id)
        if not c.connections.failed_runs_limiter.allow(f"{connection_id}:{principal.principal_id}"):
            raise HTTPException(429, "too many failed-run listings; wait a minute")
        return c.connections.failed_runs(connection_id, limit=limit, offset=offset)

    # ------------------------------------------------------------------ metrics

    @app.get("/metrics")
    def metrics(principal: Principal = reader) -> Response:
        """Prometheus text format (counts and durations only; no incident text or identities)."""
        reports = all_live_reports()
        plans = c.store.all_plans()
        events = c.audit_store.all()
        pending_count = sum(1 for p in plans if p.remediation_class is RemediationClass.AUTOMATABLE
                            and p.approval_status is ApprovalStatus.PENDING
                            and p.execution_status is ExecutionStatus.NOT_EXECUTED)
        body = render_metrics(
            incident_states=[r.state.value for r in c.store.list_incidents()],
            remediation_classes=[r["remediation_class"] for r in reports],
            plan_statuses=[(p.execution_status.value, p.executed) for p in plans],
            pending_approvals=pending_count, halted=c.store.is_halted(), events=events,
            audit_chain_valid=verify_audit_chain(events).valid, accuracy=feedback_accuracy(reports))
        return Response(body, media_type=CONTENT_TYPE)

    # ------------------------------------------------------------------ admin

    @app.post("/admin/healing/halt")
    def halt(body: ReasonRequest, principal: Principal = human_admin) -> dict[str, Any]:
        with c.lock:  # the store is shared, so one orchestrator halts every pending plan on every platform
            blocked = next(iter(c.orchestrators.values())).halt(principal, body.reason)
        return {"halted": True, "blocked_plans": sorted(blocked)}

    # SPEC Z3.2: every per-connection endpoint is served under /platform-connections/{id}/...;
    # /airflow-connections/{id}/... stays for one release. Same handler, same roles, same checks.
    for route in [r for r in app.routes if isinstance(r, APIRoute) and r.path.startswith("/airflow-connections/")]:
        app.add_api_route("/platform-connections" + route.path.removeprefix("/airflow-connections"), route.endpoint,
                          methods=sorted(route.methods), status_code=route.status_code,
                          response_class=route.response_class, name=f"{route.name}_connections")
    return app

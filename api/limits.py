"""The Limits page (SPEC Part P; GET /limits): every limit, timeout and lifetime in effect, read-only.

The rows come from this fixed list, not from the environment. Each has a plain label, the value in effect, what it
limits, what happens beyond it and where it is counted. No row shows a setting's name: every server setting is one
of B4's always-refused names, and the page shows none of them, nor any secret, credential, reference, fingerprint or
the credential-reference lists.
"""

from typing import Any

from agent.investigation import MAX_CALLS_PER_CYCLE
from core.config import Settings
from security.auth import PasswordLogin

MEMORY = "API process memory"  # fresh per process and per restart (README "Where rate limits are counted")
DATABASE = "the database"


def _row(key: str, label: str, value: str, limits: str, beyond: str, counted_in: str) -> dict[str, str]:
    return {"key": key, "label": label, "value": value, "limits": limits, "beyond": beyond, "counted_in": counted_in}


def limits_view(s: Settings, env: dict[str, str], login: PasswordLogin | None) -> list[dict[str, str]]:
    sign_ins = int(env.get("LOGIN_ATTEMPTS_PER_MINUTE") or 10)
    failed_runs = int(env.get("FAILED_RUNS_PER_MINUTE") or 12)
    rows = [
        _row("healing_cycles", "Healing cycles per failed run", str(s.max_healing_cycles),
             "investigation cycles for one failed run, re-triages included", "ESCALATED: a person decides; re-triage "
             "is refused", DATABASE),
        _row("approval_lifetime", "Approval lifetime", f"{s.approval_ttl_minutes} minutes",
             "how long an approval stays valid, checked again at execution", "EXPIRED, and the plan is BLOCKED",
             DATABASE),
        _row("high_risk_approvals", "Approvers for a HIGH-risk plan", str(s.high_risk_approvals),
             "distinct people who must approve a HIGH-risk plan", "the plan waits for more approvals", DATABASE),
        _row("tasks_per_plan", "Task instances one plan may clear", str(s.max_tasks_cleared),
             "the size of one plan's enumerated task list", "BLOCKED at policy", DATABASE),
        _row("actions_per_dag", "Recoveries per DAG per hour", f"{s.max_actions_per_dag_per_hour} per hour",
             "executed recoveries of one DAG, across all incidents", "BLOCKED at policy", DATABASE),
        _row("verification", "Verification", f"every {s.verify_poll_seconds} s for up to "
             f"{s.verify_timeout_seconds} s", "how long the agent watches a recovery",
             "INCONCLUSIVE, extended once, then ESCALATED", DATABASE),
        _row("reconcile", "Reconciling an uncertain dispatch", f"{s.reconcile_attempts} reads, "
             f"{s.reconcile_interval_seconds} s apart", "reads of Airflow after a dispatch with an unknown outcome",
             "ESCALATED; nothing is ever resent", DATABASE),
        _row("sign_ins_per_client", "Sign-in attempts per client", f"{sign_ins} per minute",
             "password sign-ins from one client address. Without a reverse proxy in front of the UI, everyone "
             "signing in through the UI shares this one budget", "429 Too Many Requests", MEMORY),
        _row("failed_sign_ins", "Failed sign-ins on this server", f"{s.failed_sign_ins_per_minute} per minute",
             "wrong passwords from every client together", "429 for every sign-in until the minute has passed. A "
             "brake on guessing at scale, not a protection for availability: enough wrong passwords block everyone's "
             "sign-ins for a minute", MEMORY),
        _row("session_lifetime", "Sign-in session", f"{s.session_ttl_minutes} minutes",
             "how long one sign-in lasts", "sign in again", DATABASE),
        _row("write_checks", "Write-access checks per connection", f"{s.write_checks_per_hour} per hour",
             "Test write access and saving write access", "429 Too Many Requests; nothing sent", MEMORY),
        _row("write_check_validity", "A verified write-access check counts for", f"{s.write_check_max_age_hours} hours",
             "how long verified write access stays verified", "not verified: approval refused, plans BLOCKED until "
             "Test write access", DATABASE),
        _row("healing_setup_requests", "Healing setup requests", f"{s.healing_setup_requests_per_pipeline_per_hour} "
             "per pipeline per hour, and 1 per person per pipeline per hour", "notices asking for healing",
             "429 Too Many Requests; nothing sent", MEMORY),
        _row("read_check_timeouts", "Read-credential check time", f"{s.connect_check_request_timeout_seconds:g} s per "
             f"request, {s.connect_check_deadline_seconds:g} s in all", "Connect, read replacement and Test",
             "the check stops and says Airflow was too slow; nothing is stored on a refusal", MEMORY),
        _row("read_checks_per_person", "Read-credential checks per person",
             f"{s.connect_checks_per_principal_per_10_minutes} per 10 minutes", "Connect, read replacement and Test",
             "429 Too Many Requests; nothing sent", MEMORY),
        _row("connection_tests", "Tests of one connection", f"{s.connection_tests_per_connection_per_hour} per hour",
             "Test, across everyone", "429 Too Many Requests; nothing sent", MEMORY),
        _row("read_checks_per_host", "Read-credential checks per Airflow host", f"{s.connect_checks_per_host_per_hour}"
             " per hour", "checks against one host and port, across everyone", "429 Too Many Requests; nothing sent",
             MEMORY),
        _row("read_checks_per_server", "Read-credential checks on this server", f"{s.connect_checks_per_hour} per hour",
             "all checks, everyone", "429 Too Many Requests; nothing sent", MEMORY),
        _row("failed_runs_list", "Failed Runs refreshes", f"{failed_runs} per minute, per person and connection",
             "reads of a connection's failed runs", "429 Too Many Requests", MEMORY),
        _row("idempotency_declaration", "An owner idempotency declaration lasts",
             f"{s.idempotency_declaration_days} days", "until it must be re-confirmed",
             "it no longer counts: rerun safety UNKNOWN, plans BLOCKED", DATABASE),
        _row("check_declaration", "A declared check task lasts", f"{s.check_declaration_days} days",
             "until it must be re-confirmed", "it no longer counts: verification is state-only", DATABASE),
        _row("retention", "A closed incident keeps its text for",
             f"{s.retention_days} days" if s.retention_days else "never purged",
             "evidence, log and DAG-code excerpts, and report and Solution card text of RESOLVED or SUPERSEDED "
             "incidents", "removed when the operator runs the purge (python -m api.cli purge); ids, verdicts and "
             "the audit log are kept", DATABASE),
        _row("investigation_calls", "Investigation reads per cycle", str(MAX_CALLS_PER_CYCLE),
             "read-only tool calls the investigator may make in one cycle", "further requests are refused; the root "
             "cause may stay UNKNOWN", "each investigation"),
        _row("log_and_evidence_size", "Log and evidence size", f"{s.max_log_bytes} bytes of log, "
             f"{s.max_evidence_bytes} bytes per evidence item, {s.max_llm_input_tokens} input tokens",
             "what is read and what an AI model may receive", "cut to the error region; the original stays in Airflow",
             "each investigation"),
        _row("waiting_for_cause", "Waiting for a cause to clear",
             (f"re-checked every {s.wait_recheck_minutes} minutes" if s.wait_recheck_minutes
              else "re-checked only when someone clicks Re-check") + f", for up to {s.wait_recheck_for_hours} hours",
             "how long a rerun held back by an overlapping run, an upstream task or a temporary problem waits "
             "(read-only re-checks; nothing runs)", "the incident comes back to a person (MANUAL_FIX_REQUIRED)",
             DATABASE),
        _row("failure_poller", "Watching for failures",
             (f"every {s.poll_interval_seconds} s, failed tasks of the last {s.poll_lookback_hours} hours, at most "
              f"{s.poll_max_new_runs} new failed runs read per connection per check") if s.poller_enabled else "off",
             "how often the agent reads Airflow for failed runs (one read per connection, then one per new failed "
             "run; read-only)", "further failed runs are read at the next check", MEMORY),
        _row("auto_register", "Registering new DAGs",
             (f"every {s.auto_register_minutes} minutes and when a connection is saved" if s.auto_register_minutes
              else "only when a connection is saved") if s.auto_register_pipelines else "off",
             "how often DAGs a connection can see are registered (every answer unknown, healing off)",
             "a DAG appears at the next check", DATABASE),
    ]
    if login is not None:
        rows.insert(8, _row("password_lockout", "Wrong passwords before a lock", f"{login.max_failures} in a row, "
                            f"then locked for {login.lockout_minutes} minutes", "password guessing on one account",
                            "the account is locked for that time (429)", DATABASE))
    if s.llm_backend is not None and s.llm_max_calls is not None and s.llm_max_cost_usd is not None:
        rows.append(_row("ai_budget", "AI calls and cost", f"{s.llm_max_calls} calls, {s.llm_max_cost_usd:g} USD",
                         "requests to the configured AI model", "requests are refused; diagnosis continues on the "
                         "deterministic rules", MEMORY))
    return rows


def limits_payload(s: Settings, env: dict[str, str], login: PasswordLogin | None) -> dict[str, Any]:
    return {"limits": limits_view(s, env, login),
            "note": "Shown only: this page changes nothing. Limits counted in API process memory start from zero "
                    "after a restart and are kept per process."}

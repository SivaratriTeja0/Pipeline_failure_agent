"""Prometheus text exposition for GET /metrics (read-only; computed from the store and the audit chain).

Only counts and durations are exported: no incident text, evidence, principal ids or block-reason
free text, so a metrics scrape never leaks log content.
"""

from collections import Counter
from collections.abc import Iterable, Sequence
from datetime import datetime
from statistics import mean

from core.models.audit import AuditEvent
from core.models.enums import AuditEventType
from evaluation.feedback import FeedbackAccuracy

CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


def _label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


class _Writer:
    def __init__(self) -> None:
        self.lines: list[str] = []

    def metric(self, name: str, kind: str, help_text: str, samples: Iterable[tuple[dict[str, str], float]]) -> None:
        self.lines += [f"# HELP {name} {help_text}", f"# TYPE {name} {kind}"]
        for labels, value in samples:
            rendered = ",".join(f'{k}="{_label(v)}"' for k, v in sorted(labels.items()))
            self.lines.append(f"{name}{{{rendered}}} {value:g}" if rendered else f"{name} {value:g}")

    def text(self) -> str:
        return "\n".join(self.lines) + "\n"


def _durations(events: Sequence[AuditEvent], start: AuditEventType, end: AuditEventType,
               key: str) -> list[float]:
    """Seconds from the first ``start`` to the first following ``end`` per incident or remediation."""
    started: dict[str, datetime] = {}
    out: list[float] = []
    for event in events:
        ident = event.incident_id if key == "incident" else event.remediation_id
        if not ident:
            continue
        if event.event_type is start and ident not in started:
            started[ident] = event.timestamp
        elif event.event_type is end and ident in started:
            out.append((event.timestamp - started.pop(ident)).total_seconds())
    return out


def render_metrics(*, incident_states: Iterable[str], remediation_classes: Iterable[str],
                   plan_statuses: Iterable[tuple[str, bool]], pending_approvals: int, halted: bool,
                   events: Sequence[AuditEvent], audit_chain_valid: bool, accuracy: FeedbackAccuracy) -> str:
    w = _Writer()
    w.metric("triage_incidents", "gauge", "Incidents by current state.",
             [({"state": s}, n) for s, n in sorted(Counter(incident_states).items())])
    w.metric("triage_reports", "gauge", "Latest triage report per incident, by remediation class.",
             [({"remediation_class": c}, n) for c, n in sorted(Counter(remediation_classes).items())])
    statuses = list(plan_statuses)
    w.metric("triage_plans", "gauge", "Remediation plans by execution status.",
             [({"execution_status": s}, n) for s, n in sorted(Counter(s for s, _ in statuses).items())])
    w.metric("triage_plans_executed", "gauge", "Plans with a confirmed LIVE dispatch.",
             [({}, sum(1 for _, executed in statuses if executed))])
    w.metric("triage_approvals_pending", "gauge", "AUTOMATABLE plans awaiting a human decision.",
             [({}, pending_approvals)])
    w.metric("triage_healing_halted", "gauge", "1 when an admin has halted all healing.", [({}, int(halted))])
    w.metric("triage_audit_events", "gauge", "Audit events recorded, by event type.",
             [({"event_type": t}, n) for t, n in sorted(Counter(e.event_type.value for e in events).items())])
    w.metric("triage_audit_chain_valid", "gauge", "1 when the hash-chained audit log verifies.",
             [({}, int(audit_chain_valid))])
    for name, help_text, values in (
        ("triage_time_to_resolution_seconds", "Incident created to resolved (mean / count).",
         _durations(events, AuditEventType.INCIDENT_CREATED, AuditEventType.INCIDENT_RESOLVED, "incident")),
        ("triage_approval_latency_seconds", "Approval requested to granted (mean / count).",
         _durations(events, AuditEventType.APPROVAL_REQUESTED, AuditEventType.APPROVAL_GRANTED, "remediation")),
    ):
        w.metric(f"{name}_mean", "gauge", help_text, [({}, round(mean(values), 3) if values else 0.0)])
        w.metric(f"{name}_count", "gauge", help_text, [({}, len(values))])
    w.metric("triage_feedback_labelled", "gauge", "Incidents with engineer feedback, by llm_mode.",
             [({"llm_mode": m.llm_mode}, m.labelled) for m in accuracy.modes])
    w.metric("triage_feedback_accuracy", "gauge", "CONFIRMED / labelled, by llm_mode (MOCK is not a real model).",
             [({"llm_mode": m.llm_mode}, m.accuracy) for m in accuracy.modes if m.accuracy is not None])
    return w.text()

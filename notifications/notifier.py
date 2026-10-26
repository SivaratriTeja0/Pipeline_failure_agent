"""Notifications (spec Part Q). Console by default; Slack and/or email when configured by env vars.

Messages never carry a link or token that approves anything: approval-request notifications link to
the Incident Details page of the authenticated UI, where a logged-in approver must act. Credentials
come only from the environment. A failing channel is logged and never breaks the caller.

    NOTIFY_SLACK_WEBHOOK_URL   Slack incoming-webhook URL
    NOTIFY_SMTP_HOST / NOTIFY_SMTP_PORT / NOTIFY_SMTP_USERNAME / NOTIFY_SMTP_PASSWORD
    NOTIFY_EMAIL_FROM / NOTIFY_EMAIL_TO (comma-separated)
    UI_BASE_URL                base URL of the Streamlit UI used in links (default http://localhost:8501)
"""

import os
import re
import smtplib
import unicodedata
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Mapping
from datetime import datetime
from email.message import EmailMessage
from enum import Enum
from typing import Any
from urllib.parse import quote

import httpx
from pydantic import BaseModel, Field

from core.logging_setup import get_logger
from core.models.remediation import RemediationPlan
from core.models.report import UniversalTriageReport
from security.pii import mask_pii
from security.secrets import scrub_secrets

_log = get_logger(__name__)


class NotificationKind(str, Enum):
    TRIAGE = "TRIAGE"
    APPROVAL_REQUEST = "APPROVAL_REQUEST"
    EXECUTION_RESULT = "EXECUTION_RESULT"
    VERIFICATION_RESULT = "VERIFICATION_RESULT"
    EXECUTION_UNCERTAIN = "EXECUTION_UNCERTAIN"
    ESCALATION = "ESCALATION"
    APPROVER_SELF_ADDED = "APPROVER_SELF_ADDED"  # SPEC L5, Part Q: an ADMIN added themselves to approver_ids
    HEALING_SETUP_REQUESTED = "HEALING_SETUP_REQUESTED"  # SPEC Part Q: an ENGINEER or ADMIN asked for healing


class Notification(BaseModel):
    kind: NotificationKind
    incident_id: str
    title: str
    fields: dict[str, Any] = Field(default_factory=dict)
    link: str | None = None

    def text(self) -> str:
        body = "\n".join(f"{k}: {v}" for k, v in self.fields.items())
        link = f"\nOpen in the authenticated UI: {self.link}" if self.link else ""
        return f"[{self.kind.value}] {self.title}\n{body}{link}"


class Notifier(ABC):
    @abstractmethod
    def send(self, notification: Notification) -> None:
        """Deliver a notification. Must not raise."""


class ConsoleNotifier(Notifier):
    def __init__(self, keep: int = 200) -> None:
        self.sent: deque[Notification] = deque(maxlen=keep)

    def send(self, notification: Notification) -> None:
        self.sent.append(notification)
        _log.info("notification", extra={"kind": notification.kind.value, "incident_id": notification.incident_id,
                                         "title": notification.title})


class SlackNotifier(Notifier):
    def __init__(self, webhook_url: str, http: httpx.Client | None = None) -> None:
        self._url = webhook_url
        self._http = http or httpx.Client(timeout=10)

    def send(self, notification: Notification) -> None:
        try:
            self._http.post(self._url, json={"text": notification.text()}).raise_for_status()
        except httpx.HTTPError as exc:
            _log.warning("slack_notification_failed", extra={"error": type(exc).__name__})


class EmailNotifier(Notifier):
    def __init__(self, host: str, port: int, sender: str, recipients: list[str],
                 username: str | None = None, password: str | None = None) -> None:
        self._host, self._port, self._sender, self._recipients = host, port, sender, recipients
        self._username, self._password = username, password

    def message(self, notification: Notification) -> EmailMessage:
        message = EmailMessage()
        message["Subject"] = f"[pipeline-triage] {_one_line(notification.title)}"  # never a newline in a header
        message["From"] = self._sender
        message["To"] = ", ".join(self._recipients)
        message.set_content(notification.text())
        return message

    def send(self, notification: Notification) -> None:
        message = self.message(notification)
        try:
            with smtplib.SMTP(self._host, self._port, timeout=10) as smtp:
                if self._username and self._password:
                    smtp.starttls()
                    smtp.login(self._username, self._password)
                smtp.send_message(message)
        except (OSError, smtplib.SMTPException) as exc:
            _log.warning("email_notification_failed", extra={"error": type(exc).__name__})


class FanoutNotifier(Notifier):
    def __init__(self, notifiers: list[Notifier]) -> None:
        self.notifiers = notifiers

    def send(self, notification: Notification) -> None:
        for notifier in self.notifiers:
            try:
                notifier.send(notification)
            except Exception as exc:  # a broken channel never breaks triage or healing
                _log.warning("notification_channel_failed", extra={"error": type(exc).__name__})


def build_notifier(env: Mapping[str, str] | None = None) -> FanoutNotifier:
    e = dict(os.environ if env is None else env)
    channels: list[Notifier] = [ConsoleNotifier()]
    if e.get("NOTIFY_SLACK_WEBHOOK_URL"):
        channels.append(SlackNotifier(e["NOTIFY_SLACK_WEBHOOK_URL"]))
    if e.get("NOTIFY_SMTP_HOST") and e.get("NOTIFY_EMAIL_TO") and e.get("NOTIFY_EMAIL_FROM"):
        channels.append(EmailNotifier(
            e["NOTIFY_SMTP_HOST"], int(e.get("NOTIFY_SMTP_PORT") or 587), e["NOTIFY_EMAIL_FROM"],
            [x.strip() for x in e["NOTIFY_EMAIL_TO"].split(",") if x.strip()],
            e.get("NOTIFY_SMTP_USERNAME") or None, e.get("NOTIFY_SMTP_PASSWORD") or None))
    return FanoutNotifier(channels)


# ----------------------------------------------------------------------------- message builders


def incident_link(ui_base_url: str, incident_id: str) -> str:
    """A link to the Incident Details page. Viewing and acting there require authentication."""
    return f"{ui_base_url.rstrip('/')}/?page=Incident+Details&incident={quote(incident_id)}"


def triage_notification(report: UniversalTriageReport, ui_base_url: str) -> Notification:
    return Notification(
        kind=NotificationKind.TRIAGE, incident_id=report.incident_id,
        title=f"Triage: {report.pipeline_id}.{report.task_id or '-'} {report.failure_category.value}",
        fields={"pipeline": report.pipeline_id, "task": report.task_id, "category": report.failure_category.value,
                "confidence": report.confidence.value, "root_cause": report.root_cause.text,
                "remediation_class": report.remediation_class.value, "rerun_safety": report.rerun_safety.value,
                "report_id": report.incident_id, "llm_mode": report.llm_mode.value},
        link=incident_link(ui_base_url, report.incident_id))


def approval_request_notification(plan: RemediationPlan, required: int, ui_base_url: str) -> Notification:
    return Notification(
        kind=NotificationKind.APPROVAL_REQUEST, incident_id=plan.incident_id,
        title=f"Approval requested: {plan.action_type.value if plan.action_type else '-'} ({plan.risk_level.value} risk)",
        fields={"plan": f"{plan.remediation_id} v{plan.plan_version}",
                "scope": plan.recovery_scope.value if plan.recovery_scope else None,
                "target": f"{plan.target.dag_id}/{plan.target.dag_run_id}" if plan.target else None,
                "task_instances": ", ".join(t.task_id for t in plan.task_instances_to_clear),
                "risk": plan.risk_level.value, "approvals_required": required,
                "expires_at": plan.expires_at.isoformat(), "execution_mode": plan.execution_mode.value,
                "note": "Review and decide in the authenticated UI. This message cannot approve anything."},
        link=incident_link(ui_base_url, plan.incident_id))


def pipeline_link(ui_base_url: str, pipeline_id: str) -> str:
    """A link to the Pipelines page. Viewing requires authentication; nothing there approves anything."""
    return f"{ui_base_url.rstrip('/')}/?page=Pipelines&pipeline={quote(pipeline_id)}"


def _one_line(value: str) -> str:
    """No newline or other control character inside a field (Part Q): control and format characters are dropped
    (escape sequences, NUL, zero-width and bidi marks), then every run of whitespace becomes one space."""
    kept = "".join(" " if ch.isspace() else ch for ch in str(value)
                   if ch.isspace() or unicodedata.category(ch) not in ("Cc", "Cf"))
    return " ".join(kept.split())


NOTE_MAX = 500  # SPEC Part O, Q: the healing setup request's note, after cleaning
# The scrubber's and masker's own placeholders (<SECRET_REDACTED:kind>, <EMAIL_1>) become [..] so that no angle
# bracket, which Slack reads as markup, is left in the note.
_PLACEHOLDER = re.compile(r"<(SECRET_REDACTED:[A-Za-z0-9_]+|[A-Z][A-Z_]*_\d+)>")
_SLACK_SPECIAL = re.compile(r"<[!@#][^>]*>")  # <!channel> <!here> <!everyone> <@U123> <#C42|general>
_AT_MENTION = re.compile(r"(?<![\w.])@(here|channel|everyone)\b", re.IGNORECASE)
_SLACK_LINK = re.compile(r"<([^<>|]*)\|([^<>]*)>")  # <url|text> -> text
_ANGLE_URL = re.compile(r"<\s*[a-z][a-z0-9+.-]*:[^<>]*>", re.IGNORECASE)  # <url> -> nothing
_MD_LINK = re.compile(r"!?\[([^\]]*)\]\(([^)]*)\)")  # [text](url) and ![alt](url) -> text


def clean_note(note: str | None) -> str:
    """SPEC Part Q: a healing setup request's note is untrusted text. Secret-scrubbed and PII-masked, stripped of
    Slack mentions and of link markup (only a link's text is kept, never its address), flattened to one line and
    capped at NOTE_MAX characters. What is left is plain text; nothing in it is a link or a mention."""
    if not note:
        return ""
    text = mask_pii(scrub_secrets(note).text).text
    text = _PLACEHOLDER.sub(r"[\1]", text)
    text = _SLACK_SPECIAL.sub(" ", text)
    text = _SLACK_LINK.sub(lambda m: f" {m.group(2)} ", text)
    text = _ANGLE_URL.sub(" ", text)
    text = _MD_LINK.sub(lambda m: f" {m.group(1)} ", text)
    text = _AT_MENTION.sub(" ", text)
    text = text.replace("<", " ").replace(">", " ")
    text = _one_line(scrub_secrets(text).text)  # again: removing markup can join the parts of a secret
    text = _PLACEHOLDER.sub(r"[\1]", text)
    return text if len(text) <= NOTE_MAX else text[: NOTE_MAX - 1].rstrip() + "…"


def approver_self_added_notification(pipeline_id: str, who: str, when: datetime, ui_base_url: str) -> Notification:
    """SPEC Part Q: names only who, which pipeline and when; a link to the authenticated UI and nothing else."""
    return Notification(kind=NotificationKind.APPROVER_SELF_ADDED, incident_id=f"pipeline:{pipeline_id}",
                        title="Approver self-added",
                        fields={"who": _one_line(who), "pipeline": _one_line(pipeline_id),
                                "when": when.isoformat()},
                        link=pipeline_link(ui_base_url, pipeline_id))


def healing_setup_notification(pipeline_id: str, who: str, when: datetime, missing: list[str], note: str,
                               ui_base_url: str) -> Notification:
    """SPEC Part Q: the pipeline, who asked (from the auth layer), when, what is still missing (computed by the
    server) and the cleaned note; a link to the authenticated UI and nothing else. It approves and changes nothing."""
    return Notification(kind=NotificationKind.HEALING_SETUP_REQUESTED, incident_id=f"pipeline:{pipeline_id}",
                        title="Healing setup requested",
                        fields={"pipeline": _one_line(pipeline_id), "who": _one_line(who), "when": when.isoformat(),
                                "missing": _one_line("; ".join(missing) if missing
                                                     else "nothing: healing is set up for this pipeline"),
                                "note": _one_line(note) or "(none)"},
                        link=pipeline_link(ui_base_url, pipeline_id))


def outcome_notification(kind: NotificationKind, incident_id: str, title: str, fields: dict[str, Any],
                         ui_base_url: str) -> Notification:
    return Notification(kind=kind, incident_id=incident_id, title=title, fields=fields,
                        link=incident_link(ui_base_url, incident_id))

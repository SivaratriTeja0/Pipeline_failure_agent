"""Solution card builder (Phase 7, X3): deterministic, from the validated report and plan.

The LLM writes prose only (``SolutionDraft``). Everything that describes what the agent would *do* is
rendered here by code from the RemediationPlan: ``what_happens_if_accepted``, the risks of the plan, the
primary action. LLM text is untrusted output:

- every string passes the secrets scrubber and the PII masker and is shown as plain text only;
- steps must cite evidence ids that exist in the report, otherwise they are dropped;
- steps that ask the reader to hand over a secret are dropped (credentials are rotated or granted in the
  owner's own secrets manager / IAM system; the agent never asks for one);
- the suggested change is withheld when prompt injection is suspected, the evidence is insufficient, the
  problem is about credentials or access, or screening finds destructive or secret-handling content.

The card carries no executable field. Nothing on it is ever applied by the agent.
"""

import re
from datetime import datetime, timezone

from pydantic import BaseModel

from core.models.enums import (
    ClaimKind,
    ContentKind,
    EvidenceCategory,
    ExecutionMode,
    IncidentState,
    LLMMode,
    RemediationClass,
    ReportStatus,
    RerunSafety,
)
from core.models.guided import (
    DraftClaim,
    FailingCode,
    FixType,
    PrimaryAction,
    SolutionCard,
    SolutionDraft,
    SuggestedChange,
)
from core.models.reasoning import Claim
from core.models.remediation import RemediationPlan
from core.models.report import UniversalTriageReport
from core.evidence.conventions import BASIS_INFERRED, TRIAGE_MARKERS, cause_cleared_basis
from core.evidence.dag_code import DAG_CODE, DagCodeInfo
from core.remediation.guidance import (NAMED_IN_THE_LOG, RETRY_WATCH, SignalLine, fill, guidance_for,
                                       primary_signal)
from core.remediation.progress import STATE_ONLY_CAVEAT
from core.remediation.waiting import waiting_text
from core.taxonomy.categories import FailureCategory
from security.change_screening import asks_for_secret, screen_suggested_change
from security.pii import mask_pii
from security.secrets import scrub_secrets

FC = FailureCategory
MAX_STEPS = 8

WILL_NOT_DO = [
    "Change your code, SQL, data, DAG files or Git repository.",
    "Change Airflow Variables, Connections or Pools, or anyone's permissions.",
    "Trigger a new DAG run, pause or unpause a DAG, or mark tasks as success or failed.",
    "Touch any DAG or run other than the one in this incident.",
    "Re-run anything without an approval from an authorised person, given for this exact plan.",
    "Ask for, store or use your passwords or keys to fix this.",
]

# Every GUIDED_MANUAL card ends with this step (Phase 8, Y3): the agent cannot trigger runs, and a code fix is only
# confirmed by a later successful run of the same task.
TEST_RUN_STEP = ("Then trigger a test run of this task in Airflow (this agent cannot trigger runs), and click "
                 "Re-check.")

_CREDENTIAL_STEP = ("Rotate or renew the expired or wrong credential, or grant the missing access, in the system "
                    "that owns it (your secrets manager, vault or IAM). Then update the Airflow Connection there. "
                    "Never paste a password or key into this agent.")

_TEMPLATES: dict[FixType, list[str]] = {
    FixType.AUTO_RETRY: [
        "Read the cause below and the evidence it cites.",
        "Check the exact plan: which task instances in run {run} will be cleared.",
        "If it looks right, click Accept & fix (approvers only), or Request approval.",
    ],
    FixType.GUIDED_MANUAL: [
        "Read the cause below and open the cited log lines in the Evidence trail.",
        "Make the change that removes the cause, in your own code, data, configuration or access system.",
        "Click I applied the fix and describe what you changed (a note for the record, not proof).",
    ],
    FixType.NO_ACTION: ["Nothing needs fixing. Review the evidence, then close the incident."],
    FixType.BLOCKED: [
        "A rerun is not safe or cannot be proven safe, so the agent will not retry.",
        "Check the target data for partial or duplicate writes before re-running anything yourself.",
    ],
    FixType.UNKNOWN: [
        "The evidence was not enough to name a cause. Open the log of task {task} in run {run} in the Evidence trail.",
        "Fix what the log shows, or ask the pipeline owner. The agent will not guess or retry.",
    ],
}
# A manual fix: the code-written guidance for the category or signal (core/remediation/guidance.py), then this.
_ATTEST_STEP = "Click I applied the fix and describe what you changed (a note for the record, not proof)."

# BLOCKED because rerun safety is UNKNOWN (not UNSAFE): nothing says the rerun would cause harm, it is just not proven.
# R8 (target write unknown) is the usual reason on Airflow: the platform cannot report whether a task wrote to its
# target, so the pipeline has to say so in its own log (core/evidence/conventions.py).
TRIAGE_MARKER_LINE = "[triage] target_write=none_confirmed failure_stage=pre_write"
NOT_PROVEN_HEADLINE = "A rerun is blocked because its safety is not proven."
_NOT_PROVEN_STEP = ("Rerun safety is UNKNOWN: the agent could not prove that re-running this task cannot duplicate or "
                    "corrupt data ({rules}). Nothing indicates harm; safety is simply not proven, so the agent will "
                    "not retry.")
_MARKER_STEP = ("This task's log does not say whether it wrote to its target before failing, and Airflow cannot tell. "
                "The DAG author can add one log line, printed before any write: \"" + TRIAGE_MARKER_LINE + "\". Log it "
                "only when it is true (e.g. at the start of the task, before the first write). The agent reads it only "
                "from the failed attempt's own log. The one-line helper dag_helpers/triage_marker.py does it: call "
                "before_first_write() before the first write. For an overwrite, upsert, full refresh or snapshot "
                "task with no state mechanism, an engineer can instead make an owner idempotency declaration on "
                "Register Pipeline.")
_NOT_PROVEN_MANUAL_STEP = ("Until then, check the target data yourself, and re-run the task in Airflow if it is safe "
                           "to do so.")

# SPEC Part P, "Healing not set up yet": the class was lowered to MANUAL_FIX_REQUIRED only because the pipeline cannot
# heal (no action capability, e.g. no write access saved). The agent records HEALING_NOT_SET_UP in the report.
HEALING_NOT_SET_UP = ("healing not set up: a rerun would be proposed once this pipeline can heal; its healing "
                      "checklist on Pipelines says what is missing")
HEALING_NOT_SET_UP_HEADLINE = "A rerun would likely fix this, but healing is not set up for this pipeline yet."
_HEALING_NOT_SET_UP_STEPS = [
    "The healing checklist on Pipelines says what is missing for {dag} (an engineer can use Ask an admin to set up "
    "healing on this card).",
    "Once it is done, click Diagnose again: the agent reads the run again and can then propose clearing the failed "
    "task instances, which an approver must approve.",
    "Meanwhile, re-run task {task} in Airflow yourself only if it is safe to do so.",
]
# SPEC Z4.1: the incident waits (read-only re-checks) for a cause that may still clear. Code-written, never LLM prose.
_WAITING_STEPS = [
    "The agent is waiting for {waiting}. It re-checks Airflow read-only every few minutes; nothing is re-run while "
    "it waits.",
    "When it sees that the cause has cleared, it diagnoses the run again and can propose clearing the failed task "
    "instances of run {run}; an approver must approve that. You can also click Re-check yourself.",
    "If the cause has not cleared within the waiting window, or the run is changed outside the agent, the incident "
    "comes back to a person.",
]
WAITING_ENDED_HEADLINE = "The agent stopped waiting for the cause to clear; a person needs to decide."
_WAITING_ENDED_STEPS = [
    "{summary}",
    "Look at run {run} of DAG {dag} in Airflow: check whether the cause of the failure of task {task} has gone.",
    "Re-run task {task} in Airflow yourself only if it is safe to do so, then close this incident with a note.",
]


def waiting_effect(waiting: str) -> str:
    return (f"Nothing yet: I am waiting for {waiting}, re-checking read-only. When it has cleared I will diagnose "
            "again and may propose clearing the failed task instances of this run; that proposal needs its own "
            "approval.")


def waiting_ended_card(card: SolutionCard, summary: str, task: str, run: str, dag: str, now: datetime) -> SolutionCard:
    """The card once waiting ended (SPEC Z4.1): written by code from the re-check's own summary, never by the LLM,
    so it no longer says the agent is waiting."""
    ids = next((s.evidence_ids for s in card.steps if s.evidence_ids), [])
    steps = [Claim(claim_id=f"c-step-wait-ended-{n}", kind=ClaimKind.RECOMMENDATION, evidence_ids=ids,
                   text=text.format(summary=summary, task=task, run=run, dag=dag))
             for n, text in enumerate(_WAITING_ENDED_STEPS, start=1)]
    return card.model_copy(update={
        "headline": WAITING_ENDED_HEADLINE, "steps": steps, "waiting_for": None, "suggested_change": None,
        "what_happens_if_accepted": "Nothing: no plan exists. The agent stopped waiting and will not re-run anything.",
        "primary_action": None, "llm_written": [], "created_at": now})


_HEADLINES: dict[FixType, str] = {
    FixType.AUTO_RETRY: "A temporary problem stopped the task; a retry should fix it.",
    FixType.GUIDED_MANUAL: "The task needs a fix only a person can make.",
    FixType.NO_ACTION: "Nothing is broken; no action is needed.",
    FixType.BLOCKED: "A retry could damage data, so it is blocked.",
    FixType.UNKNOWN: "The cause could not be determined from the evidence.",
}


def _retry_steps(report: UniversalTriageReport, plan: RemediationPlan | None, names: dict[str, str],
                 anchor_ids: list[str]) -> list[Claim]:
    """AUTO_RETRY steps written by code from this incident: why a retry should work, why re-running is safe, exactly
    what is cleared, what to watch afterwards, then the decision. Each cites evidence from the incident. Evidence
    text is untrusted and shown cleaned; nothing a person must not rely on is stated as fact."""
    by_id = {e.evidence_id: e for e in report.evidence}
    steps: list[Claim] = []

    def step(key: str, text: str, ids: list[str]) -> None:
        ids = [i for i in ids if i in by_id] or anchor_ids
        if ids:
            steps.append(Claim(claim_id=f"c-step-retry-{key}", text=text, kind=ClaimKind.RECOMMENDATION,
                               evidence_ids=ids))

    cleared = [by_id[i] for i in (plan.cause_cleared_evidence_ids if plan else []) if i in by_id]
    if cleared:
        bases = {cause_cleared_basis(e.metadata) for e in cleared}
        basis = (f"INFERRED: seen on other work sharing a resource, not on task {names['task']} itself, so the fix "
                 "confidence is capped at MEDIUM" if BASIS_INFERRED in bases
                 else f"DIRECT: seen on task {names['task']} itself or the exact thing it depends on")
        seen = "; ".join(clean_text(e.description, 300) for e in cleared)
        step("cleared", f"Why a retry should work: {seen} ({basis}).", [e.evidence_id for e in cleared])

    deciding = [f"{t.rule}: {t.detail}" if t.detail else t.rule for t in report.rerun_safety_rule_trace
                if t.matched and t.outcome in (RerunSafety.SAFE, RerunSafety.SAFE_WITH_CONDITIONS)]
    markers = [e for e in report.evidence if isinstance(e.metadata.get(TRIAGE_MARKERS), dict)]
    said = ""
    if markers:
        values = markers[0].metadata[TRIAGE_MARKERS]
        tw, fs = set(values.get("target_write") or []), set(values.get("failure_stage") or [])
        said = (" The failed attempt's own log says it stopped before its first write ([triage] marker, reported by "
                "the task itself, not verified)." if tw == {"none_confirmed"} and fs == {"pre_write"} else
                f" The failed attempt's own log reports target_write={','.join(sorted(tw)) or '?'}, "
                f"failure_stage={','.join(sorted(fs)) or '?'} ([triage] marker, reported by the task itself).")
    rules = "; ".join(clean_text(r, 200) for r in deciding) or "see the rule trace"
    step("safe", f"Why re-running is safe: rerun safety is {report.rerun_safety.value} ({rules}).{said}",
         [e.evidence_id for e in markers])

    if plan is not None and plan.task_instances_to_clear:
        listed = ", ".join(f"{t.task_id} (try {t.try_number}, {t.observed_state})" for t in plan.task_instances_to_clear)
        step("plan", f"Check the exact plan: it clears {listed} in run {names['run']} of DAG {names['dag']}, and "
                     "nothing else. The agent re-checks Airflow first and stops if anything changed.", anchor_ids)

    watch = RETRY_WATCH.get(report.failure_category or FailureCategory.OTHER_UNKNOWN,
                            RETRY_WATCH[FailureCategory.OTHER_UNKNOWN])
    step("watch", "After the retry: " + fill(watch, **names), anchor_ids)
    step("decide", _TEMPLATES[FixType.AUTO_RETRY][-1], anchor_ids)
    return steps


class CardBuild(BaseModel):
    card: SolutionCard
    suppressed_reason: str | None = None


def clean_text(text: str, limit: int = 1000) -> str:
    """Untrusted text for display: secrets redacted, PII masked, control characters removed."""
    scrubbed = mask_pii(scrub_secrets(text).text).text
    printable = "".join(ch for ch in scrubbed if ch == "\n" or ch >= " ")
    return printable.strip()[:limit]


# The Variable's name in Airflow 2's and Airflow 3's wording; Airflow keys use only these characters.
_VARIABLE_NAME = re.compile(r"\bVariable\s+[`'\"]?([A-Za-z0-9_.-]{1,250})[`'\"]?\s+(?:does\s+not\s+exist|not\s+found)",
                            re.IGNORECASE)


def variable_named(signal: SignalLine | None) -> str:
    """The missing Variable's name for the card, inert: a code span of a strictly patterned name, only when the
    scrubbers leave it unchanged (a name that looks like a secret or PII is not shown). Otherwise the generic words."""
    if signal is None or signal.signal != "MISSING_VARIABLE":
        return NAMED_IN_THE_LOG
    match = _VARIABLE_NAME.search(signal.line)
    if match is None:
        return NAMED_IN_THE_LOG
    name = match.group(1)
    return f"`{name}`" if clean_text(name, 250) == name else NAMED_IN_THE_LOG


def fix_type_for(report: UniversalTriageReport) -> FixType:
    rc = report.remediation_class
    if rc is RemediationClass.NO_ACTION_REQUIRED:
        return FixType.NO_ACTION
    if rc is RemediationClass.AUTOMATABLE:
        return FixType.AUTO_RETRY
    if rc is RemediationClass.BLOCKED:
        return FixType.BLOCKED
    if report.status is not ReportStatus.COMPLETE or report.failure_category is FC.OTHER_UNKNOWN:
        return FixType.UNKNOWN
    return FixType.GUIDED_MANUAL


def _safety_not_proven(report: UniversalTriageReport) -> bool:
    return report.remediation_class is RemediationClass.BLOCKED and report.rerun_safety is RerunSafety.UNKNOWN


def _rule_matched(report: UniversalTriageReport, rule: str) -> bool:
    return any(t.rule == rule and t.matched for t in report.rerun_safety_rule_trace)


def render_plan_effect(plan: RemediationPlan | None, fix_type: FixType, execution_mode: ExecutionMode,
                       *, safety_not_proven: bool = False) -> str:
    """What the agent will do if the person accepts. Rendered from the plan only, never LLM-written."""
    if plan is None and safety_not_proven:
        return "Nothing: rerun safety is not proven, so no plan exists."
    if plan is None or plan.target is None or plan.action_type is None:
        if fix_type is FixType.GUIDED_MANUAL:
            return ("Nothing yet. After you make the fix and click I applied the fix, I will read Airflow again "
                    "(read-only). If a later run shows the fix worked and a rerun is safe, I will propose clearing the "
                    "failed task instances of this run; that proposal needs its own approval.")
        return {FixType.NO_ACTION: "Nothing: no change is needed.",
                FixType.BLOCKED: "Nothing: a rerun is not safe or cannot be proven safe, so no plan exists.",
                FixType.UNKNOWN: "Nothing: the evidence is insufficient, so no plan exists."}.get(
                    fix_type, "Nothing: there is no executable plan.")
    items = ", ".join(
        f"{t.task_id}{'' if t.map_index is None else f'[{t.map_index}]'} (try {t.try_number}, {t.observed_state})"
        for t in plan.task_instances_to_clear)
    count = len(plan.task_instances_to_clear)
    verb = "I would only record that I would clear" if execution_mode is ExecutionMode.DRY_RUN else "I will clear"
    text = (f"{verb} these {count} task instance(s) in run {plan.target.dag_run_id} of DAG {plan.target.dag_id}: "
            f"{items}; nothing else. No new DAG run, no other DAG, no code or configuration change. Before acting I "
            "re-check Airflow; if anything changed, I stop.")
    if execution_mode is ExecutionMode.DRY_RUN:
        text += " DRY_RUN: nothing in Airflow will change."
    return text


def primary_action_for(fix_type: FixType, state: IncidentState, incident_id: str,
                       plan: RemediationPlan | None) -> PrimaryAction | None:
    """The one next step, as a label and an existing authenticated endpoint. Derived from the live state."""
    if state in (IncidentState.AWAITING_FIX_CONFIRMATION, IncidentState.AWAITING_CAUSE_CLEARED):
        return PrimaryAction(label="Re-check", endpoint=f"/incidents/{incident_id}/recheck")
    if state in (IncidentState.AWAITING_APPROVAL, IncidentState.PLAN_PROPOSED) and plan is not None:
        return PrimaryAction(label="Accept & fix", endpoint=f"/remediation/{plan.remediation_id}/approve")
    if state is IncidentState.MANUAL_FIX_REQUIRED and fix_type is FixType.GUIDED_MANUAL:
        return PrimaryAction(label="I applied the fix", endpoint=f"/incidents/{incident_id}/fix-applied")
    return None


PAUSED_NOTE = "The DAG is paused in Airflow, so no scheduled run will come until someone unpauses it."


def test_run_step(next_run_at: datetime | None, *, now: datetime | None = None, paused: bool = False) -> str:
    """The closing step of every manual-fix card, with the next scheduled run as an alternative when known. A paused
    DAG says so; a time already past is never shown as upcoming (Stage 1, 2026-11-09: the scheduler was stopped)."""
    if paused:
        return f"{TEST_RUN_STEP} {PAUSED_NOTE}"
    if next_run_at is None:
        return TEST_RUN_STEP
    when = next_run_at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    if now is not None and next_run_at <= now:
        return (f"{TEST_RUN_STEP} The next scheduled run was due at {when} and has not started: check that the "
                "Airflow scheduler is running.")
    return f"{TEST_RUN_STEP} Or wait until the next scheduled run at {when}, then click Re-check."


FAILING_CODE_NOTE = ("Read from Airflow with the read-only account. It shows where the error occurred in the DAG "
                     "file, not why it happened.")


def failing_code_for(report: UniversalTriageReport) -> FailingCode | None:
    """SPEC Part H: the card's "Where the error occurred" section, from the failed task's DAG-file reading only. The
    excerpt (already scrubbed and masked) is carried as text for inert display; nothing here interprets it."""
    item = next((e for e in report.evidence if e.content_kind is ContentKind.DAG_CODE_EXCERPT
                 and e.metadata.get("task_id") in (None, report.task_id)
                 and e.execution_id == report.execution_id), None)
    if item is None or not isinstance(item.metadata.get(DAG_CODE), dict):
        return None
    info = DagCodeInfo.model_validate(item.metadata[DAG_CODE])
    return FailingCode(status=info.status.value, file_name=info.dag_file, line=info.line, first_line=info.first_line,
                       label=info.label, note=FAILING_CODE_NOTE,
                       code=item.value if isinstance(item.value, str) else None, evidence_id=item.evidence_id)


def _cited(draft: DraftClaim, known: set[str]) -> list[str]:
    return [i for i in dict.fromkeys(draft.evidence_ids) if i in known]


def build_solution_card(*, report: UniversalTriageReport, plan: RemediationPlan | None, draft: SolutionDraft | None,
                        injection_suspected: bool, execution_mode: ExecutionMode, now: datetime,
                        next_run_at: datetime | None = None, paused: bool = False) -> CardBuild:
    fix_type = fix_type_for(report)
    known = {e.evidence_id for e in report.evidence}
    root_ids = [i for i in report.root_cause.evidence_ids if i in known]
    log_ids = [e.evidence_id for e in report.evidence if e.category in (EvidenceCategory.LOG, EvidenceCategory.STACK_TRACE)
               and e.content_kind is ContentKind.TEXT]
    anchor_ids = root_ids or [i for i in report.primary_failure.evidence_ids if i in known] or log_ids[:1]
    llm_written: list[str] = []
    limitations: list[str] = []
    # Phase 2.3: code-written guidance naming the task, run, DAG and log line. A real model's prose wins when it passes
    # every check; scripted MOCK prose is still screened (and its drops recorded) but never shown in its place.
    live_prose = draft is not None and report.llm_mode is LLMMode.LIVE
    signal = primary_signal(report)
    guide = guidance_for(report, signal)
    names = {"task": report.task_id or "(unknown task)", "run": report.platform_run_id or report.execution_id,
             "dag": report.pipeline_id, "variable": variable_named(signal)}

    def named(text: str) -> str:
        return fill(text, **names)

    # headline + plain cause. A BLOCKED headline states a safety fact computed by code: never LLM-written.
    not_proven = _safety_not_proven(report)
    not_set_up = report.remediation_class is RemediationClass.MANUAL_FIX_REQUIRED and HEALING_NOT_SET_UP in report.limitations
    waiting = (waiting_text(report.failure_category)
               if report.incident_state is IncidentState.AWAITING_CAUSE_CLEARED else None)
    headline = NOT_PROVEN_HEADLINE if not_proven else _HEADLINES[fix_type]
    if waiting is not None:
        headline = (f"{guide.reading} stopped task {names['task']}; a retry should fix it once the cause clears, so "
                    "the agent is waiting.")
    elif not_set_up:
        headline = HEALING_NOT_SET_UP_HEADLINE
    elif fix_type is FixType.GUIDED_MANUAL:
        headline = f"{guide.reading} stopped task {names['task']}; a person needs to fix it."
    elif fix_type is FixType.AUTO_RETRY:
        headline = f"{guide.reading} stopped task {names['task']}; it has cleared since, so a retry should fix it."
    if draft is not None and fix_type not in (FixType.UNKNOWN, FixType.BLOCKED) and not not_set_up and waiting is None:
        cleaned = clean_text(draft.headline, 160)
        if cleaned and live_prose:
            headline = cleaned
            llm_written.append("headline")
    plain_cause = report.root_cause
    if fix_type is not FixType.UNKNOWN:
        cause_ids = ([signal.evidence_id] if signal is not None and signal.evidence_id in known else []) or anchor_ids
        said = f" Its log says: \"{clean_text(signal.line, 240)}\"." if signal is not None else ""
        if cause_ids:
            plain_cause = Claim(
                claim_id="c-card-cause", kind=ClaimKind.INFERENCE, evidence_ids=cause_ids,
                text=(f"Task {names['task']} in run {names['run']} of DAG {names['dag']} failed.{said} "
                      f"{named(guide.explanation)}"),
                evidence_categories=sorted({e.category for e in report.evidence if e.evidence_id in cause_ids},
                                           key=lambda c: c.value))
    if draft is not None and fix_type is not FixType.UNKNOWN:
        ids = _cited(draft.plain_cause, known)
        text = clean_text(draft.plain_cause.text)
        if ids and text:
            if live_prose:
                plain_cause = Claim(claim_id="c-card-cause", text=text, kind=ClaimKind.INFERENCE, evidence_ids=ids,
                                    evidence_categories=sorted({e.category for e in report.evidence
                                                                if e.evidence_id in ids}, key=lambda c: c.value))
                llm_written.append("plain_cause")
        else:
            limitations.append("AI-written cause dropped: it cited no evidence from this incident")

    # steps
    steps: list[Claim] = []
    credential_problem = report.failure_category is FC.SECURITY_AUTHORIZATION
    if credential_problem and anchor_ids:
        steps.append(Claim(claim_id="c-step-credential", text=_CREDENTIAL_STEP, kind=ClaimKind.RECOMMENDATION,
                           evidence_ids=anchor_ids))
    fixed: list[Claim] = []  # code-written steps that lead the card (never replaced by AI steps)
    if waiting is not None and anchor_ids:
        fixed += [Claim(claim_id=f"c-step-wait-{n}", text=named(text.replace("{waiting}", waiting)),
                        kind=ClaimKind.RECOMMENDATION,
                        evidence_ids=anchor_ids) for n, text in enumerate(_WAITING_STEPS, start=1)]
    elif not_set_up and anchor_ids:
        fixed += [Claim(claim_id=f"c-step-setup-{n}", text=named(text), kind=ClaimKind.RECOMMENDATION,
                        evidence_ids=anchor_ids) for n, text in enumerate(_HEALING_NOT_SET_UP_STEPS, start=1)]
    elif not_proven and anchor_ids:
        deciding = [f"{t.rule}: {t.detail}" for t in report.rerun_safety_rule_trace
                    if t.matched and t.outcome is RerunSafety.UNKNOWN] or ["no rule established safety"]
        fixed.append(Claim(claim_id="c-step-not-proven", text=_NOT_PROVEN_STEP.format(rules="; ".join(deciding)),
                           kind=ClaimKind.RECOMMENDATION, evidence_ids=anchor_ids))
        if _rule_matched(report, "R8"):
            fixed.append(Claim(claim_id="c-step-marker", text=_MARKER_STEP, kind=ClaimKind.RECOMMENDATION,
                               evidence_ids=anchor_ids))
        fixed.append(Claim(claim_id="c-step-not-proven-manual", text=_NOT_PROVEN_MANUAL_STEP,
                           kind=ClaimKind.RECOMMENDATION, evidence_ids=anchor_ids))
    if (draft is not None and fix_type in (FixType.GUIDED_MANUAL, FixType.AUTO_RETRY, FixType.BLOCKED)
            and not not_set_up and waiting is None):
        for n, step in enumerate(draft.steps, start=1):
            ids = _cited(step, known)
            text = clean_text(step.text, 600)
            if not text:
                continue
            if asks_for_secret(text):
                limitations.append(f"AI-written step {n} dropped: it asked for a secret")
                continue
            if not ids:
                limitations.append(f"AI-written step {n} dropped: it cited no evidence from this incident")
                continue
            if live_prose:
                steps.append(Claim(claim_id=f"c-step-{n}", text=text, kind=ClaimKind.RECOMMENDATION, evidence_ids=ids))
        if any(s.claim_id.startswith("c-step-") and s.claim_id != "c-step-credential" for s in steps):
            llm_written.append("steps")
    if not fixed and not any(s.claim_id != "c-step-credential" for s in steps) and anchor_ids:
        if fix_type is FixType.AUTO_RETRY:  # written by code from this incident (rehearsal 2026-10-15)
            steps += _retry_steps(report, plan, names, anchor_ids)
        else:
            written = [*guide.steps, _ATTEST_STEP] if fix_type is FixType.GUIDED_MANUAL else _TEMPLATES[fix_type]
            steps += [Claim(claim_id=f"c-step-t{n}", text=named(text), kind=ClaimKind.RECOMMENDATION,
                            evidence_ids=anchor_ids) for n, text in enumerate(written, start=1)]
    steps = fixed + steps
    if fix_type is FixType.GUIDED_MANUAL and not not_set_up and waiting is None:
        steps = [s for s in steps[:MAX_STEPS - 1]]
        steps.append(Claim(claim_id="c-step-test-run", text=test_run_step(next_run_at, now=now, paused=paused),
                           kind=ClaimKind.RECOMMENDATION,
                           evidence_ids=anchor_ids))
    steps = steps[:MAX_STEPS]

    # suggested change
    suggested: SuggestedChange | None = None
    suppressed: str | None = None
    proposed = draft.suggested_change if draft is not None else None
    if proposed is not None:
        if waiting is not None:
            suppressed = "no change is suggested while the agent waits for the cause to clear"
        elif fix_type is not FixType.GUIDED_MANUAL:
            suppressed = f"no change is suggested for a {fix_type.value} fix"
        elif injection_suspected:
            suppressed = "instruction-like text was found in the evidence (possible prompt injection)"
        elif report.status is not ReportStatus.COMPLETE:
            suppressed = f"evidence is insufficient (report {report.status.value})"
        elif credential_problem and proposed.kind != "instruction":
            suppressed = "credentials and access are changed in the owner's own system, not by pasted code"
        else:
            screen = screen_suggested_change(proposed.text)
            if not screen.ok:
                suppressed = "screening failed: " + "; ".join(screen.reasons)
            else:
                suggested = SuggestedChange(kind=proposed.kind, language=clean_text(proposed.language or "", 32) or None,
                                            text=clean_text(proposed.text, 4000))
                llm_written.append("suggested_change")

    # risks: from the plan (code), then AI-written ones (labelled)
    risks: list[str] = []
    if plan is not None:
        risks.append(f"Risk level {plan.risk_level.value} (computed by code from the environment and scope).")
        risks.append(plan.rollback_description)
        risks += [f"Condition to confirm: {c.text}" for c in plan.conditions]
    risks.append(STATE_ONLY_CAVEAT)
    if draft is not None:
        for risk in draft.risks:
            cleaned = clean_text(risk, 300)
            if cleaned and not asks_for_secret(cleaned):
                risks.append(f"(AI-written) {cleaned}")
    if report.llm_mode.value == "MOCK":
        limitations.append("llm_mode=MOCK: the headline, cause and steps are written by code from the diagnosis; "
                           "any suggested change and AI risks are scripted, not written by a real model")

    card = SolutionCard(
        incident_id=report.incident_id,
        investigation_cycle=report.investigation_cycles[-1].cycle if report.investigation_cycles else 1,
        remediation_id=plan.remediation_id if plan else None, headline=headline, plain_cause=plain_cause,
        fix_type=fix_type, steps=steps, suggested_change=suggested, suggested_change_suppressed=suppressed,
        what_happens_if_accepted=(waiting_effect(waiting) if waiting is not None
                                  else render_plan_effect(plan, fix_type, execution_mode, safety_not_proven=not_proven)),
        waiting_for=waiting,
        what_the_agent_will_not_do=list(WILL_NOT_DO), risks=risks, root_cause_confidence=report.confidence,
        remediation_confidence=report.remediation_confidence, rerun_safety=report.rerun_safety,
        remediation_class=report.remediation_class, verification_caveat=STATE_ONLY_CAVEAT,
        primary_action=primary_action_for(fix_type, report.incident_state, report.incident_id, plan),
        failing_code=failing_code_for(report), llm_written=llm_written, limitations=limitations, created_at=now)
    return CardBuild(card=card, suppressed_reason=suppressed)

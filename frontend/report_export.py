"""Printable incident report (Markdown) for postmortems, built from the API's report JSON.

Evidence is listed by id, category, reliability and description only; raw log values stay in the
system. The one exception is the scrubbed DAG-file excerpt (SPEC Part H), fenced as plain text. Every plan is marked NOT EXECUTED unless a LIVE dispatch was confirmed (spec Part P).
"""

import csv
import io
import re
from typing import Any

STATE_ONLY_CAVEAT = "State-only verification: a task reaching success does not prove the data is correct."


# ----------------------------------------------------------------------------- the failing line (SPEC Part H)
# Everything from the DAG file or the log is untrusted: the app shows it with st.text / st.code, and the report puts it
# inside a fence it cannot close.

FAILING_CODE_TITLE = "Where the error occurred"


def failing_code_line(failing: dict[str, Any]) -> str:
    """One plain-text line: where, which lines are shown, and the code-written label."""
    where = f"line {failing['line']} of {failing['file_name']}" if failing.get("line") else failing["file_name"]
    code = failing.get("code") or ""
    shown = ""
    if code and failing.get("first_line"):
        last = failing["first_line"] + len(code.splitlines()) - 1
        shown = f" (lines {failing['first_line']}-{last} shown)"
    return f"{where}{shown}: {failing['label']}"


def fence_for(text: str) -> str:
    """A backtick fence longer than any run of backticks in ``text`` (at least four), so the text cannot close it."""
    longest = max((len(m) for m in re.findall(r"`+", text)), default=0)
    return "`" * max(4, longest + 1)


def failing_code_markdown(failing: dict[str, Any] | None) -> list[str]:
    """The report section: fixed text outside, everything untrusted inside one fenced ``text`` block."""
    if not failing:
        return []
    body = failing_code_line(failing) + ("\n\n" + failing["code"].rstrip("\n") if failing.get("code") else "")
    fence = fence_for(body)
    return [f"## {FAILING_CODE_TITLE}", "", "Read from Airflow with the read-only account. It shows where the error "
            "occurred in the DAG file, not why it happened.", "", f"{fence}text", body, fence, ""]


def failing_code_from_report(report: dict[str, Any]) -> dict[str, Any] | None:
    """The failed task's DAG-file reading (SPEC Part H), from the report's evidence: the typed content_kind and the
    adapter-set dag_code metadata, never a text convention."""
    for e in report.get("evidence") or []:
        info = (e.get("metadata") or {}).get("dag_code")
        if e.get("content_kind") == "DAG_CODE_EXCERPT" and isinstance(info, dict) \
                and (e.get("metadata") or {}).get("task_id") in (None, report.get("task_id")):
            return {"file_name": info.get("dag_file") or "the DAG file", "line": info.get("line"),
                    "first_line": info.get("first_line"), "label": info.get("label") or "",
                    "code": e.get("value") if isinstance(e.get("value"), str) else None}
    return None


def _cell(value: Any) -> str:
    text = "-" if value is None or value == "" else str(value)
    return text.replace("|", "\\|").replace("\n", " ")


def _table(headers: list[str], rows: list[list[Any]]) -> list[str]:
    if not rows:
        return ["_None._", ""]
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    out += ["| " + " | ".join(_cell(v) for v in row) + " |" for row in rows]
    return out + [""]


def _basis(conditions: list[dict[str, Any]]) -> list[str]:
    return _table(["condition", "passed", "detail"],
                  [[c["name"], "yes" if c["passed"] else "no", c.get("detail")] for c in conditions])


def incident_markdown(report: dict[str, Any], audit: list[dict[str, Any]] | None = None,
                      generated_at: str | None = None) -> str:
    r = report
    lines = [f"# Incident report: {r['pipeline_id']} · {r.get('task_id') or '-'}", ""]
    if generated_at:
        lines += [f"_Generated {generated_at} UTC from the triage API. llm_mode={r['llm_mode']}"
                  + (" (scripted mock output; diagnostic accuracy not validated)" if r["llm_mode"] == "MOCK" else "")
                  + "._", ""]
    lines += ["## Summary", ""]
    lines += _table(["field", "value"], [
        ["Incident", r["incident_id"]], ["Platform", r["platform"]], ["Pipeline", r["pipeline_id"]],
        ["Task", r.get("task_id")], ["Execution", r["execution_id"]], ["Attempt", r.get("attempt_number")],
        ["Incident state", r["incident_state"] + (" (dry run complete: nothing was sent to Airflow)"
                                                  if r.get("dry_run_complete") else "")], ["Report status", r["status"]],
        ["Failure category", f"{r['failure_category']} / {r.get('failure_subcategory') or '-'}"],
        ["Remediation class", r["remediation_class"]], ["State mechanism", r["state_mechanism"]],
        ["Created", r.get("created_at")]])
    lines += ["## Confidence and safety", ""]
    lines += _table(["root-cause confidence", "remediation confidence", "rerun safety"],
                    [[r["confidence"], r["remediation_confidence"], r["rerun_safety"]]])
    lines += ["## Diagnosis", "", f"**Root cause.** {r['root_cause']['text']}", "",
              f"**Primary failure.** {r['primary_failure']['text']}", "",
              f"**Suggested fix (guidance only, not executed).** {r['suggested_fix']['claim']['text']}", ""]
    if r.get("impact"):
        lines += [f"**Impact.** {r['impact']}", ""]
    if r.get("downstream_symptoms"):
        lines += ["**Downstream symptoms**", ""] + [f"- {s['text']}" for s in r["downstream_symptoms"]] + [""]
    lines += ["### Root-cause confidence basis", ""] + _basis(r.get("confidence_basis") or [])
    lines += ["### Remediation confidence basis", ""] + _basis(r.get("remediation_confidence_basis") or [])
    lines += failing_code_markdown(failing_code_from_report(r))
    lines += ["## Rerun safety", "", r.get("rerun_safety_reason") or "-", ""]
    lines += _table(["rule", "matched", "outcome", "detail"],
                    [[t["rule"], "yes" if t["matched"] else "no", t.get("outcome"), t.get("detail")]
                     for t in r.get("rerun_safety_rule_trace") or [] if t["matched"]])
    lines += ["## Evidence", ""]
    lines += _table(["id", "category", "reliability", "temporal", "description"],
                    [[e["evidence_id"], e["category"], e["reliability"], e["temporal_label"], e["description"]]
                     for e in r.get("evidence") or []])
    lines += ["## Investigation trail (Hypothesis → Tool → Evidence → Decision)", ""]
    lines += _table(["hypothesis", "tool", "evidence", "decision"],
                    [[t["hypothesis_id"], t["tool"], ", ".join(t["evidence_ids"]), t["decision"]]
                     for t in r.get("tool_calls") or []])
    lines += ["## Hypotheses", ""]
    lines += _table(["id", "category", "status", "statement"],
                    [[h["hypothesis_id"], h["category"], h["status"], h["statement"]]
                     for h in (r.get("hypotheses") or []) + (r.get("rejected_hypotheses") or [])])
    lines += ["## Missing evidence and limitations", ""]
    lines += [f"- missing: {m}" for m in r.get("missing_evidence") or []]
    lines += [f"- {m}" for m in r.get("limitations") or []] or ["_None._"]
    lines += [""]
    plan = r.get("remediation_plan")
    lines += ["## Remediation", ""]
    if not plan:
        lines += [f"No executable plan (remediation class {r['remediation_class']}).", ""]
    else:
        target = plan.get("target") or {}
        executed = "EXECUTED (LIVE dispatch confirmed)" if plan.get("executed") else "NOT EXECUTED"
        lines += [f"**{executed}**", ""]
        lines += _table(["field", "value"], [
            ["Action", plan.get("action_type")], ["Scope", plan.get("recovery_scope")],
            ["Target", f"{target.get('dag_id')} / {target.get('dag_run_id')}"], ["Risk", plan.get("risk_level")],
            ["Approval", plan.get("approval_status")], ["Approved by", plan.get("approved_by")],
            ["Execution", f"{plan.get('execution_status')} ({plan.get('execution_mode')})"],
            ["Block reason", plan.get("block_reason")],
            ["Verification", f"{plan.get('verification_status')} ({plan.get('verification_depth')})"]])
        lines += ["Task instances:", ""] + [
            f"- {t['task_id']} (try {t.get('try_number')}, observed {t.get('observed_state')})"
            for t in plan.get("task_instances_to_clear") or []] + [""]
        lines += [f"Rollback: {plan.get('rollback_description') or '-'}", "", f"_{STATE_ONLY_CAVEAT}_", ""]
    if r.get("feedback_status"):
        lines += ["## Engineer review", ""]
        lines += _table(["feedback", "actual root cause", "note"],
                        [[r["feedback_status"], r.get("actual_root_cause"), r.get("human_note")]])
    if audit:
        lines += ["## Audit trail", ""]
        lines += _table(["seq", "time", "actor", "event"],
                        [[e["seq"], e["timestamp"], e["actor"], e["event_type"]] for e in audit])
    return "\n".join(lines).rstrip() + "\n"


# ----------------------------------------------------------------------------- the Reports page (SPEC Part P)

REPORT_COLUMNS = ("pipeline", "task", "run", "headline", "class", "rerun safety", "state", "time")
NO_HEADLINE = "(no solution card)"
_IN_PROGRESS = {"DETECTED", "INVESTIGATING", "DIAGNOSED", "APPROVED", "POLICY_VALIDATING", "REVALIDATING", "EXECUTING",
                "VERIFYING", "RECONCILING", "RE_INVESTIGATING"}
_CLOSED_WITHOUT_FIX = {"REJECTED", "EXPIRED", "CANCELLED"}
# (label for one, label for several), in the order the summary lists them
_OUTCOMES = (("fixed and verified", "fixed and verified"), ("awaiting approval", "awaiting approval"),
             ("in progress", "in progress"), ("needs a person", "need a person"),
             ("closed by a person", "closed by a person"), ("closed without a fix", "closed without a fix"),
             ("no action needed", "no action needed"), ("finished dry run", "finished dry runs"))
# The same words as status_view.state_label (tests/unit/test_reports_view.py keeps them equal): an incident that ended
# only because a DRY_RUN finished is a finished dry run, never one that needs a person or was fixed.
_DRY_RUN_ENDS = {"ESCALATED": "Dry run: nothing sent (ESCALATED)", "RESOLVED": "Dry run: nothing sent (closed by a person)"}


def _dry_run_end(r: dict[str, Any]) -> bool:
    return r.get("dry_run_complete") is True and r.get("incident_state") in _DRY_RUN_ENDS


def _outcome(state: str, verification: str | None) -> str:
    if state == "RESOLVED":
        return "fixed and verified" if verification == "VERIFIED" else "closed by a person"
    if state in ("AWAITING_APPROVAL", "PLAN_PROPOSED"):
        return "awaiting approval"
    if state == "NO_ACTION_REQUIRED":
        return "no action needed"
    if state in _IN_PROGRESS:
        return "in progress"
    if state in _CLOSED_WITHOUT_FIX:
        return "closed without a fix"
    if state == "AWAITING_CAUSE_CLEARED":
        return "waiting for the cause to clear"
    return "needs a person"  # MANUAL_FIX_REQUIRED, AWAITING_FIX_CONFIRMATION, BLOCKED, ESCALATED, EXECUTION_UNCERTAIN


def report_rows(reports: list[dict[str, Any]], include_superseded: bool = False) -> list[dict[str, Any]]:
    """One row per incident, newest first. Superseded incidents (replaced by a re-triage) only when asked for."""
    shown = [r for r in reports if include_superseded or r.get("incident_state") != "SUPERSEDED"]
    return [{"incident": r["incident_id"], "pipeline": r.get("pipeline_id"), "task": r.get("task_id"),
             "run": r.get("execution_id"), "headline": r.get("headline") or NO_HEADLINE,
             "class": r.get("remediation_class"), "rerun safety": r.get("rerun_safety"),
             "state": _DRY_RUN_ENDS[r["incident_state"]] if _dry_run_end(r) else r.get("incident_state"),
             "time": r.get("created_at"),
             "_outcome": "finished dry run" if _dry_run_end(r) else _outcome(r.get("incident_state") or "",
                                                                              r.get("verification_status"))}
            for r in sorted(shown, key=lambda r: r.get("created_at") or "", reverse=True)]


def outcome_summary(rows: list[dict[str, Any]]) -> str:
    """"5 incidents: 1 fixed and verified, 4 need a person" (outcomes with no incident are left out)."""
    if not rows:
        return "No incidents"
    counts: dict[str, int] = {}
    for row in rows:
        counts[row["_outcome"]] = counts.get(row["_outcome"], 0) + 1
    parts = [f"{counts[one]} {one if counts[one] == 1 else several}" for one, several in _OUTCOMES if counts.get(one)]
    return f"{len(rows)} incident{'' if len(rows) == 1 else 's'}: " + ", ".join(parts)


def _public(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if not k.startswith("_")}


def reports_csv(rows: list[dict[str, Any]]) -> str:
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=["incident", *REPORT_COLUMNS], lineterminator="\n")
    writer.writeheader()
    writer.writerows(_public(r) for r in rows)
    return out.getvalue()


def _inert(value: Any) -> str:
    return _cell(value).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def reports_markdown(rows: list[dict[str, Any]], generated_at: str) -> str:
    """The rows shown, as a readable report. Every cell is escaped so no text in it renders as markup or a link."""
    headers = ["incident", *REPORT_COLUMNS]
    lines = ["# Incident report", "", f"Generated {generated_at}. {outcome_summary(rows)}.", ""]
    if rows:
        lines += ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
        lines += ["| " + " | ".join(_inert(r.get(h)) for h in headers) + " |" for r in rows]
    return "\n".join(lines).rstrip() + "\n"

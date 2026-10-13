"""Printable incident report (Markdown) for postmortems, built from the API's report JSON.

Evidence is listed by id, category, reliability and description only; raw log values stay in the
system. Every plan is marked NOT EXECUTED unless a LIVE dispatch was confirmed (spec Part P).
"""

from typing import Any

STATE_ONLY_CAVEAT = "State-only verification: a task reaching success does not prove the data is correct."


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

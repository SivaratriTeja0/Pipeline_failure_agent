"""Scripted mock investigator and planner (llm_mode = MOCK).

The script is deterministic and simple: it reads the trusted structured context, requests a
fixed sequence of allowlisted tools, then concludes from the deterministic pre-classifier's
top candidate. It validates plumbing (schemas, loop limits, grounding, safety gates), not
diagnostic accuracy, and every report produced with it is labeled MOCK.
"""

import json
from typing import Any

from agent.llm_provider import LLMRequest

TOOL_ORDER = ("get_upstream_status", "get_configuration", "get_downstream_status")

SIGNAL_SUBCATEGORY = {
    "SCHEMA_COLUMN_MISMATCH": "column_missing",
    "AUTHORIZATION_FAILURE": "permission_denied",
    "RESOURCE_MEMORY_FAILURE": "memory",
    "NETWORK_CONNECTIVITY_FAILURE": None,
    "TIMEOUT": "timeout_network",
    "MISSING_OBJECT": "missing_object",
    "QUOTA_EXCEEDED": "throttling",
    "DQ_GATE_FAILURE": "rule_violation",
    "UPSTREAM_FAILED": "upstream_failed",
    "DUPLICATE_KEY": "duplicate_keys",
    "IMPORT_FAILURE": None,
    "PROCESS_KILLED": "memory",
    "DISK_FULL": "disk_full",
    "TLS_FAILURE": "bad_connection_config",
    "LOCK_CONTENTION": "lock_contention",
    "UNDEFINED_CONNECTION": "missing_object",
    "MISSING_VARIABLE": "missing_object",
    "WORKER_LOST": "node_loss",
    "ZOMBIE_TASK": "scheduler_issue",
    "INVALID_PARAMETER_VALUE": "wrong_parameter",
}


def _open_hypotheses(signals: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not signals:
        return [{"hypothesis_id": "h1", "category": "OTHER_UNKNOWN", "subcategory": None,
                 "statement": "[MOCK] unrecognized failure", "supporting_evidence_ids": [],
                 "contradicting_evidence_ids": [], "missing_evidence": [], "status": "OPEN"}]
    top = signals[0]
    return [{"hypothesis_id": f"h{i}", "category": cat, "subcategory": None,
             "statement": f"[MOCK] {top['normalized_signal']} may indicate {cat}", "supporting_evidence_ids": [],
             "contradicting_evidence_ids": [], "missing_evidence": list(top.get("needs_evidence", [])),
             "status": "OPEN"} for i, cat in enumerate(top["candidate_categories"], start=1)]


def _investigate(ctx: dict[str, Any]) -> dict[str, Any]:
    allow = set(ctx.get("allowlist", []))
    called = set(ctx.get("called", []))
    recognized = [s for s in ctx.get("signals", []) if s["normalized_signal"] != "UNRECOGNIZED"]
    if ctx.get("calls_remaining", 0) > 0:
        for tool in TOOL_ORDER:
            if tool in allow and tool not in called:
                return {"action": "call_tool", "reasoning": f"[MOCK] collect {tool}",
                        "hypotheses": _open_hypotheses(recognized),
                        "tool_call": {"tool": tool, "args": {}}, "conclusion": None}

    signals = [s for s in ctx.get("signals", []) if s["normalized_signal"] != "UNRECOGNIZED"]
    evidence = ctx.get("evidence", [])
    if not signals:
        return {"action": "conclude", "reasoning": "[MOCK] no recognizable signal", "hypotheses": [],
                "tool_call": None, "conclusion": {
                    "root_cause_known": False, "category": "OTHER_UNKNOWN", "subcategory": None,
                    "root_cause": {"text": "Root cause could not be determined from available evidence.",
                                   "evidence_ids": []},
                    "primary_failure": {"text": "The task failed with an unrecognized error.",
                                        "evidence_ids": [e["id"] for e in evidence if e["category"] == "LOG"][:1]},
                    "contributing_causes": [], "suggested_fix": "Investigate manually; collect more evidence.",
                    "impact": "", "confidence": "LOW", "rerun_safety_opinion": None, "limitations": []}}

    top = signals[0]
    category = top["candidate_categories"][0]
    subcategory = SIGNAL_SUBCATEGORY.get(top["normalized_signal"])
    signal_ids = [e["id"] for e in evidence if e.get("normalized_signal") == top["normalized_signal"]]
    trace_ids = [e["id"] for e in evidence if e["category"] == "STACK_TRACE"]
    cleared_ids = [e["id"] for e in evidence if e.get("cause_cleared_candidate")]
    # Phase 2.5: a sensor that timed out was waiting for something upstream, as a capable model would read it.
    sensor_ids = [e["id"] for e in evidence if e.get("duration_reading") == "SENSOR_WAIT"]
    if top["normalized_signal"] == "TIMEOUT" and sensor_ids and "UPSTREAM_DEPENDENCY" in top["candidate_categories"]:
        category, subcategory = "UPSTREAM_DEPENDENCY", "late_arrival"
    # SPEC L9a: the failed task is a declared check task and no network, infrastructure, resource or authorization
    # signal is present, so a capable model reads its failure as a data problem.
    if (ctx.get("declared_check") or {}).get("steer_to_data_quality"):
        category, subcategory = "DATA_QUALITY", "rule_violation"
    support = list(dict.fromkeys(signal_ids + trace_ids + sensor_ids + cleared_ids))
    hypotheses = [{"hypothesis_id": "h1", "category": category,
                   "subcategory": subcategory,
                   "statement": f"[MOCK] {top['normalized_signal']} indicates {category}",
                   "supporting_evidence_ids": support, "contradicting_evidence_ids": [],
                   "missing_evidence": [], "status": "CONFIRMED"}]
    for i, rival in enumerate([c for c in top["candidate_categories"] if c != category], start=2):
        hypotheses.append({"hypothesis_id": f"h{i}", "category": rival, "subcategory": None,
                           "statement": f"[MOCK] rival explanation: {rival}",
                           "supporting_evidence_ids": [], "contradicting_evidence_ids": [],
                           "missing_evidence": list(top.get("needs_evidence", [])), "status": "INCONCLUSIVE"})
    return {"action": "conclude", "reasoning": "[MOCK] concluded from top pre-classifier candidate",
            "hypotheses": hypotheses, "tool_call": None, "conclusion": {
                "root_cause_known": True, "category": category,
                "subcategory": subcategory,
                "root_cause": {"text": f"[MOCK] {top['raw_signal']}", "evidence_ids": support},
                "primary_failure": {"text": f"[MOCK] task {ctx.get('task_id')} failed: {top['raw_signal']}",
                                    "evidence_ids": signal_ids or support},
                "contributing_causes": [],
                "suggested_fix": f"[MOCK] address {category.lower().replace('_', ' ')} cause, then re-run",
                "impact": "", "confidence": "HIGH", "rerun_safety_opinion": None, "limitations": []}}


def _plan(ctx: dict[str, Any]) -> dict[str, Any]:
    cited = list(dict.fromkeys(ctx.get("cause_cleared_evidence_ids", []) + ctx.get("supporting_evidence_ids", [])))
    return {"rationale": f"[MOCK] The cause appears cleared (evidence {', '.join(cited[:3])}); "
                         f"{ctx.get('action_type')} recovers the existing failed run.",
            "rationale_evidence_ids": cited, "expected_effect": "", "conditions_text": {},
            "recommend_manual": False, "manual_reason": None}


_MANUAL_STEPS: dict[str, tuple[str, ...]] = {
    "SOURCE_SCHEMA_DRIFT": ("[MOCK] Compare the columns the task reads with the source table; one it needs is missing "
                            "or renamed.", "[MOCK] Restore the column in the source, or update the task to the new "
                            "name, in your repository.", "[MOCK] Trigger a test run of the DAG in Airflow, then click "
                            "I applied the fix."),
    "CODE_LOGIC_BUG": ("[MOCK] Open the stack trace: the task code does not handle a value it received.",
                       "[MOCK] Change the task code in your repository to handle it, and deploy as usual.",
                       "[MOCK] Trigger a test run of the DAG in Airflow, then click I applied the fix."),
    "SECURITY_AUTHORIZATION": ("[MOCK] The task's login was refused: its credential expired or lacks access.",
                               "[MOCK] Rotate the credential in your secrets manager, or grant the access in IAM, then "
                               "update the Airflow Connection there.", "[MOCK] Trigger a test run, then click I applied "
                               "the fix."),
    "CONFIGURATION": ("[MOCK] A setting or object the task needs is missing or wrong.",
                      "[MOCK] Correct it where it is managed (Airflow UI or your deployment config).",
                      "[MOCK] Trigger a test run, then click I applied the fix."),
}
_MOCK_CHANGE: dict[str, dict[str, Any]] = {
    "CODE_LOGIC_BUG": {"kind": "code", "language": "python",
                       "text": "# [MOCK] example only - guard against a missing value before using it\n"
                               "amount = row.get(\"amount\") or 0\ntotal = amount + fee"},
    "SOURCE_SCHEMA_DRIFT": {"kind": "instruction", "language": None,
                            "text": "[MOCK] Add the missing column back to the source view, or map the task to the "
                                    "column's new name."},
}


def _mock_label(text: str) -> str:
    return text if text.startswith("[MOCK") else f"[MOCK] {text}"


def _solution(ctx: dict[str, Any]) -> dict[str, Any]:
    root = ctx.get("root_cause") or {}
    ids = [i for i in root.get("evidence_ids", []) if i in set(ctx.get("evidence_ids", []))][:3]
    category = ctx.get("failure_category", "OTHER_UNKNOWN")
    fix_type = ctx.get("fix_type")
    if fix_type == "AUTO_RETRY" and ctx.get("fix_attested"):
        steps: tuple[str, ...] = ("[MOCK] Your fix was confirmed: the task succeeded in a later run in Airflow.",
                                  "[MOCK] Re-running the original failed run fills in the data it missed.",
                                  "[MOCK] Check the exact plan below, then accept it if it looks right.")
    elif fix_type == "AUTO_RETRY":
        steps = ("[MOCK] The failure looks temporary and the evidence shows it has cleared.",
                 "[MOCK] Check the exact plan below, then accept it if it looks right.")
    elif fix_type == "GUIDED_MANUAL":
        steps = _MANUAL_STEPS.get(category, ("[MOCK] Fix the cause shown in the cited log lines.",
                                             "[MOCK] Trigger a test run, then click I applied the fix."))
    else:
        steps = ("[MOCK] Review the cited evidence.",)
    return {"headline": f"[MOCK] {category.replace('_', ' ').capitalize()} stopped task {ctx.get('task_id')}",
            "plain_cause": {"text": _mock_label(root.get("text") or "The cause is described in the evidence."),
                            "evidence_ids": ids},
            "steps": [{"text": s, "evidence_ids": ids} for s in steps],
            "suggested_change": _MOCK_CHANGE.get(category) if fix_type == "GUIDED_MANUAL" else None,
            "risks": ["[MOCK] Re-running before the cause is fixed will fail again."]}


def scripted_triage(request: LLMRequest) -> str:
    if request.role == "planner":
        return json.dumps(_plan(request.context))
    if request.role == "solution":
        return json.dumps(_solution(request.context))
    return json.dumps(_investigate(request.context))

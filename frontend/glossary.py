"""Plain meanings of the agent's terms, for tooltips and the sidebar glossary (new-user improvements).

Display only: nothing here decides anything; the API does. Each meaning is one or two plain sentences.
"""

GLOSSARY: dict[str, str] = {
    # what the agent concluded about a failure
    "Root-cause confidence": "How sure the agent is about why the run failed, from the evidence it read. HIGH needs "
                             "several independent, current signals that agree.",
    "Remediation confidence": "How sure the agent is that re-running would now work: the cause has cleared and a "
                              "re-run is safe. Only MEDIUM or HIGH can lead to an automatic fix.",
    "Rerun safety": "Whether running the failed task again could damage data, worked out by fixed rules from what "
                    "the task writes and what it remembers. The AI never decides it.",
    "HIGH": "Strong, consistent evidence.",
    "MEDIUM": "Some evidence, with gaps.",
    "LOW": "Too little evidence to rely on.",
    "SAFE": "Running the task again cannot damage data.",
    "SAFE_WITH_CONDITIONS": "Safe only if the listed conditions hold; the approver must confirm each one.",
    "UNKNOWN": "The agent cannot tell whether a re-run is safe (often: it cannot see whether the failed attempt "
               "already wrote). It never re-runs such a task automatically.",
    "UNSAFE": "Running the task again could duplicate or damage data, so it is never re-run automatically.",
    # what can be done
    "AUTOMATABLE": "A re-run plan exists. Nothing runs until a listed approver accepts that exact plan.",
    "MANUAL_FIX_REQUIRED": "A person must fix the cause first (code, data, configuration or access). The agent "
                           "says where to look and re-checks after you tell it the fix is in.",
    "NO_ACTION_REQUIRED": "Nothing is broken: the task already succeeded on a retry, or a data-quality check "
                          "stopped bad data as designed.",
    "BLOCKED": "A re-run would fit, but it is not safe or not provable now, so the agent will not offer it.",
    "Cause-cleared evidence": "A sign, read after the failure, that the cause has gone away (e.g. the upstream task "
                              "has since succeeded).",
    "DIRECT": "Cause-cleared evidence about the failed thing itself or what it depends on.",
    "INFERRED": "Cause-cleared evidence from something that only shares a resource with the failed task. Weaker: "
                "the approver is told so.",
    # how healing is controlled
    "DRY_RUN": "The server only records what it would have cleared. Nothing in Airflow changes.",
    "LIVE": "Approved plans really clear the failed task instances in Airflow.",
    "HEALING_ENABLED": "The server-wide switch for healing, set by the person who runs this agent.",
    "Healing switch": "A pipeline's own switch for healing, set by a HUMAN ADMIN on Register Pipeline.",
    "Approver": "A person listed for the pipeline who may accept a plan. The ADMIN role alone never approves.",
    "HUMAN ADMIN": "A person (not a service account) with the ADMIN role: turns healing on, saves write access and "
                   "chooses approvers.",
    "Principal": "An account on the agent: a person (HUMAN) or a service (SERVICE).",
    "Plan hash": "A fingerprint of the exact plan. An approval counts only for that exact plan; any change needs a "
                 "new approval.",
    "Write access": "A separate Airflow account that may only clear task instances, saved by an ADMIN. LIVE healing "
                    "uses it only once it is verified.",
    # what the agent is told about tasks
    "State mechanism": "What a task remembers between runs (a watermark, a checkpoint, or nothing). A re-run after "
                       "a partial run could skip or repeat data when it remembers something.",
    "[triage] marker": "One log line a DAG can write before its first write (dag_helpers/triage_marker.py), so the "
                       "agent can tell whether a failed attempt wrote anything.",
    "Idempotency declaration": "An owner's statement that re-running a task gives the same result whatever the "
                               "failed attempt wrote. It is not evidence, and it expires.",
    "Check task": "A task that only checks data written by other tasks and fails when the check fails. A passing "
                  "check after a fix is recorded, but it does not prove the data is correct.",
    "upstream_failed": "Airflow's state for a task that did not run because a task it depends on failed.",
    "SUPERSEDED": "An old incident replaced by a new diagnosis of the same failed run.",
}

SIDEBAR_ORDER = list(GLOSSARY)


def explain(*terms: str) -> str:
    """The meanings of the given terms that the glossary knows, as one tooltip text."""
    return " ".join(f"{t}: {GLOSSARY[t]}" if len(terms) > 1 else GLOSSARY[t] for t in terms if t in GLOSSARY)

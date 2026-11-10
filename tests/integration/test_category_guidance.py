"""Phase 2.3: a plain-language guidance per failure category and signal, written by code.

Without a model (MOCK), a Solution card's headline, cause and steps used to be scripted placeholder text. They now
come from deterministic guidance that names the task, the run, the DAG and the exact log line, and says what to do.
A real model's prose still wins when it passes every check; the guidance is its fallback. Screening of AI text is
unchanged. The guidance never asks for a secret and never suggests a destructive command.
"""

import pytest

from core.evidence.normalizer import NormalizedSignal
from core.models.enums import ExecutionMode, LLMMode
from core.models.guided import DraftClaim, FixType, SolutionDraft
from core.models.report import UniversalTriageReport
from core.remediation.guidance import CATEGORY_GUIDANCE, SIGNAL_GUIDANCE, guidance_for
from core.remediation.solution_card import TEST_RUN_STEP, build_solution_card
from core.taxonomy.categories import FailureCategory
from security.change_screening import asks_for_secret, screen_suggested_change
from tests.integration.test_guided_fix import RUN, card_of, concluded, diagnose, guided_api, set_error

CASES = [  # (log line, category, subcategory, a phrase the steps must contain)
    ("airflow.exceptions.AirflowNotFoundException: The conn_id `warehouse_prod` isn't defined",
     "CONFIGURATION", "missing_object", "Admin > Connections"),
    ("KeyError: 'Variable sales_threshold does not exist'", "CONFIGURATION", "missing_object", "Admin > Variables"),
    ("ModuleNotFoundError: No module named 'pandas_gbq'", "CODE_LOGIC_BUG", None, "requirements"),
    ("OSError: [Errno 28] No space left on device", "INFRASTRUCTURE", "disk_full", "disk"),
    ("ssl.SSLCertVerificationError: [SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed",
     "CONFIGURATION", "bad_connection_config", "certificate"),
    ("INFO - Task exited with return code -9", "RESOURCE_QUOTA", "memory", "memory"),
    ("TypeError: unsupported operand type(s) for +: 'NoneType' and 'int'", "CODE_LOGIC_BUG", "unhandled_case",
     "stack trace"),
]


@pytest.mark.parametrize("line, category, subcategory, phrase", CASES)
def test_without_a_model_the_card_names_the_task_run_and_log_line_and_says_what_to_do(line, category, subcategory,
                                                                                        phrase):
    api, _ = guided_api(provider=concluded(category, subcategory))
    set_error(api, line)
    incident_id = diagnose(api)
    card = card_of(api, incident_id)["card"]
    assert card["fix_type"] == "GUIDED_MANUAL"
    assert "load" in card["headline"] and "[MOCK" not in card["headline"]
    cause = card["plain_cause"]["text"]
    assert "load" in cause and RUN in cause and "sales_etl" in cause and line[:40] in cause and "[MOCK" not in cause
    steps = [s["text"] for s in card["steps"]]
    assert any(phrase.lower() in s.lower() for s in steps), steps
    assert steps[-1].startswith(TEST_RUN_STEP)  # the manual-fix ending is unchanged
    report = api.get(f"/triage/{incident_id}").json()
    known = {e["evidence_id"] for e in report["evidence"]}
    assert card["plain_cause"]["evidence_ids"] and set(card["plain_cause"]["evidence_ids"]) <= known
    for step in card["steps"]:
        assert step["evidence_ids"] and set(step["evidence_ids"]) <= known
        assert not asks_for_secret(step["text"])
    assert not {"headline", "plain_cause", "steps"} & set(card["llm_written"])


def test_the_hero_retry_card_is_specific_too():
    api, _ = guided_api()
    card = card_of(api, diagnose(api))["card"]
    assert card["fix_type"] == "AUTO_RETRY"
    assert "load" in card["headline"] and "[MOCK" not in card["headline"]
    assert "Connection reset by peer" in card["plain_cause"]["text"] and RUN in card["plain_cause"]["text"]
    assert any(RUN in s["text"] for s in card["steps"])


def test_a_secret_in_the_log_line_is_masked_in_the_cause():
    api, _ = guided_api(provider=concluded("SECURITY_AUTHORIZATION", "expired_credential"))
    set_error(api, "psycopg2.OperationalError: permission denied for user etl@corp.example with "
                   "password=Sup3rS3cret!x")  # check-no-secrets: allow (deliberate fake test data)
    card = card_of(api, diagnose(api))["card"]
    text = card["plain_cause"]["text"] + " ".join(s["text"] for s in card["steps"])
    assert "Sup3rS3cret" not in text and "etl@corp.example" not in text
    assert "secrets manager" in card["steps"][0]["text"]  # the code-written credential step still leads


# ------------------------------------------------------------------ the guidance table itself


def test_every_category_and_every_recognised_signal_has_guidance():
    assert set(CATEGORY_GUIDANCE) == set(FailureCategory)
    assert set(SIGNAL_GUIDANCE) == {s for s in NormalizedSignal if s is not NormalizedSignal.UNRECOGNIZED}


def test_no_guidance_asks_for_a_secret_or_suggests_a_destructive_command():
    for guide in [*CATEGORY_GUIDANCE.values(), *SIGNAL_GUIDANCE.values()]:
        for text in [guide.reading, guide.explanation, *guide.steps]:
            assert text and not asks_for_secret(text), text
            assert screen_suggested_change(text).ok, text
            assert "{" not in text.replace("{task}", "").replace("{run}", "").replace("{dag}", "").replace(
                    "{variable}", ""), text


def _report_from(api, incident_id) -> UniversalTriageReport:
    return UniversalTriageReport.model_validate(api.get(f"/triage/{incident_id}").json())


def test_a_signal_that_does_not_fit_the_diagnosed_category_falls_back_to_the_category_guidance():
    api, _ = guided_api(provider=concluded("CODE_LOGIC_BUG", "unhandled_case"))
    set_error(api, "OSError: [Errno 28] No space left on device")  # a disk signal, but diagnosed as a code bug
    report = _report_from(api, diagnose(api))
    guide = guidance_for(report)
    assert guide is not None
    assert guide.reading == CATEGORY_GUIDANCE[FailureCategory.CODE_LOGIC_BUG].reading


def test_a_real_models_valid_prose_still_wins_and_the_guidance_is_its_fallback():
    api, _ = guided_api(provider=concluded("CODE_LOGIC_BUG", "unhandled_case"))
    set_error(api, "TypeError: unsupported operand type(s) for +: 'NoneType' and 'int'")
    report = _report_from(api, diagnose(api)).model_copy(update={"llm_mode": LLMMode.LIVE})
    log_id = next(e.evidence_id for e in report.evidence if e.category.value in ("LOG", "STACK_TRACE"))
    draft = SolutionDraft(headline="The amount was empty", plain_cause=DraftClaim(text="amount was None",
                                                                                  evidence_ids=[log_id]),
                          steps=[DraftClaim(text="Default the amount to 0 in transform.py", evidence_ids=[log_id])])
    card = build_solution_card(report=report, plan=None, draft=draft, injection_suspected=False,
                               execution_mode=ExecutionMode.DRY_RUN, now=report.created_at).card
    assert card.headline == "The amount was empty" and card.steps[0].text.startswith("Default the amount")
    assert {"headline", "plain_cause", "steps"} <= set(card.llm_written)
    uncited = draft.model_copy(update={"steps": [DraftClaim(text="Just fix it", evidence_ids=[])],
                                       "plain_cause": DraftClaim(text="no citation", evidence_ids=[])})
    card = build_solution_card(report=report, plan=None, draft=uncited, injection_suspected=False,
                               execution_mode=ExecutionMode.DRY_RUN, now=report.created_at).card
    assert "stack trace" in " ".join(s.text for s in card.steps)  # dropped AI steps -> code guidance
    assert "TypeError" in card.plain_cause.text and card.fix_type is FixType.GUIDED_MANUAL

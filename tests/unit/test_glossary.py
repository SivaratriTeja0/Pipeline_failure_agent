"""The glossary covers every value the API can show for the incident's headline facts, in plain words."""

import sys
from pathlib import Path

import pytest

from core.models.enums import ConfidenceLevel, RemediationClass, RerunSafety

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "frontend"))
from glossary import GLOSSARY, explain  # noqa: E402


@pytest.mark.parametrize("value", [*RemediationClass, *RerunSafety, *ConfidenceLevel])
def test_every_class_safety_and_confidence_value_has_a_plain_meaning(value):
    assert GLOSSARY.get(value.value), f"no glossary entry for {value.value}"


@pytest.mark.parametrize("term", ["Root-cause confidence", "Remediation confidence", "Rerun safety", "DRY_RUN",
                                  "LIVE", "HEALING_ENABLED", "HUMAN ADMIN", "Plan hash", "[triage] marker",
                                  "Idempotency declaration", "Check task", "State mechanism", "SUPERSEDED",
                                  "upstream_failed", "Cause-cleared evidence", "DIRECT", "INFERRED", "Principal"])
def test_the_jargon_the_readiness_review_listed_is_explained(term):
    assert GLOSSARY.get(term)


def test_meanings_are_short_and_end_as_sentences():
    for term, meaning in GLOSSARY.items():
        assert meaning.endswith("."), term
        assert len(meaning) <= 260, term


def test_explain_joins_known_terms_and_skips_unknown_ones():
    assert explain("SAFE") == GLOSSARY["SAFE"]
    both = explain("Rerun safety", "UNSAFE", "no-such-term")
    assert both.startswith("Rerun safety: ") and "UNSAFE: " in both and "no-such-term" not in both

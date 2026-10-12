"""A-08: identifier checks with Python's re reject a trailing newline (``$`` alone would accept "id\\n")."""

import pytest
from pydantic import ValidationError

from adapters.airflow.client import _seg
from core.models.base import PIPELINE_ID_RE, RUN_ID_RE, TASK_ID_RE
from core.models.remediation import PlanTarget
from security.prompt_injection import wrap_evidence


@pytest.mark.parametrize("regex,value", [(PIPELINE_ID_RE, "sales_etl"), (TASK_ID_RE, "load"),
                                         (RUN_ID_RE, "scheduled__2026-10-08T00:00:00+00:00")])
def test_valid_ids_match_and_a_trailing_newline_does_not(regex, value):
    assert regex.match(value)
    assert regex.match(value + "\n") is None and regex.match(value + "\nx") is None


def test_url_segments_and_evidence_ids_refuse_a_trailing_newline():
    with pytest.raises(ValueError):
        _seg("sales_etl\n", PIPELINE_ID_RE, "dag_id")
    with pytest.raises(ValueError):
        wrap_evidence("ev-1\n", "content")


def test_pydantic_patterns_still_reject_it():
    with pytest.raises(ValidationError):
        PlanTarget(dag_id="sales_etl\n", dag_run_id="r1")

"""Reports page helpers (SPEC Part P): one row per incident, the outcome summary, CSV and Markdown exports."""

import csv
import io

from frontend.report_export import (REPORT_COLUMNS, outcome_summary, report_rows, reports_csv,
                                    reports_markdown)


def report(incident_id: str, state: str, created_at: str, **extra) -> dict:
    return {"incident_id": incident_id, "pipeline_id": "sales_daily_etl", "task_id": "load_daily_sales",
            "execution_id": "scheduled__2026-01-01T00:00:00+00:00", "headline": f"headline of {incident_id}",
            "remediation_class": "AUTOMATABLE", "rerun_safety": "SAFE", "incident_state": state,
            "verification_status": None, "created_at": created_at, **extra}


REPORTS = [
    report("inc-old", "SUPERSEDED", "2026-10-21T04:00:00+00:00"),
    report("inc-fixed", "RESOLVED", "2026-10-21T05:00:00+00:00", verification_status="VERIFIED"),
    report("inc-manual", "MANUAL_FIX_REQUIRED", "2026-10-21T06:00:00+00:00", remediation_class="MANUAL_FIX_REQUIRED"),
    report("inc-blocked", "BLOCKED", "2026-10-21T07:00:00+00:00", remediation_class="BLOCKED"),
    report("inc-waiting", "AWAITING_APPROVAL", "2026-10-21T08:00:00+00:00"),
    report("inc-ok", "NO_ACTION_REQUIRED", "2026-10-21T09:00:00+00:00", remediation_class="NO_ACTION_REQUIRED"),
]


def test_one_row_per_incident_newest_first_with_the_spec_columns():
    rows = report_rows(REPORTS)
    assert [r["incident"] for r in rows] == ["inc-ok", "inc-waiting", "inc-blocked", "inc-manual", "inc-fixed"]
    assert [k for k in rows[0] if not k.startswith("_")] == ["incident", *REPORT_COLUMNS]  # _outcome: internal
    assert REPORT_COLUMNS == ("pipeline", "task", "run", "headline", "class", "rerun safety", "state", "time")
    assert rows[-1]["headline"] == "headline of inc-fixed" and rows[-1]["run"].startswith("scheduled__2026-01-01")


def test_superseded_incidents_are_hidden_unless_asked_for():
    assert "inc-old" not in [r["incident"] for r in report_rows(REPORTS)]
    assert "inc-old" in [r["incident"] for r in report_rows(REPORTS, include_superseded=True)]


def test_a_missing_headline_is_shown_as_such_never_invented():
    rows = report_rows([report("inc-x", "BLOCKED", "2026-10-21T04:00:00+00:00", headline=None)])
    assert rows[0]["headline"] == "(no solution card)"


def test_outcome_summary_counts_each_outcome_and_skips_zeros():
    assert outcome_summary(report_rows(REPORTS)) == (
        "5 incidents: 1 fixed and verified, 1 awaiting approval, 2 need a person, 1 no action needed")
    assert outcome_summary(report_rows([REPORTS[2]])) == "1 incident: 1 needs a person"
    assert outcome_summary([]) == "No incidents"


def test_resolved_without_verification_is_not_counted_as_fixed():
    closed = report("inc-closed", "RESOLVED", "2026-10-21T05:00:00+00:00", verification_status="NOT_VERIFIED")
    assert outcome_summary(report_rows([closed])) == "1 incident: 1 closed by a person"


def test_csv_export_has_the_shown_rows_and_columns():
    rows = report_rows(REPORTS)
    parsed = list(csv.DictReader(io.StringIO(reports_csv(rows))))
    assert [r["incident"] for r in parsed] == [r["incident"] for r in rows]
    assert list(parsed[0]) == ["incident", *REPORT_COLUMNS]


def test_markdown_export_is_a_readable_report_with_inert_cells():
    hostile = report("inc-h", "BLOCKED", "2026-10-21T04:00:00+00:00", headline="a | b <script>x</script>\nnext")
    text = reports_markdown(report_rows([hostile, REPORTS[1]]), generated_at="2026-10-21 10:00 UTC")
    assert text.startswith("# Incident report\n")
    assert "Generated 2026-10-21 10:00 UTC." in text and "2 incidents: 1 fixed and verified, 1 needs a person" in text
    assert "| incident | pipeline | task | run | headline | class | rerun safety | state | time |" in text
    assert "<script>" not in text and "&lt;script&gt;" in text and "a \\| b" in text  # inert in any renderer
    assert "\nnext" not in text  # a newline in a cell cannot break the table


def test_a_finished_dry_run_is_counted_and_labelled_as_on_overview():
    """Third walkthrough (2026-11-02): Reports said "1 needs a person" for a finished dry run that Overview lists as a
    finished dry run. Both now use the same label and keep it apart from incidents that need a person."""
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "frontend"))
    from status_view import state_label

    reports = [report("inc-dry", "ESCALATED", "2026-10-21T10:00:00+00:00", dry_run_complete=True),
               report("inc-closed-dry", "RESOLVED", "2026-10-21T11:00:00+00:00", dry_run_complete=True),
               report("inc-esc", "ESCALATED", "2026-10-21T12:00:00+00:00", dry_run_complete=False)]
    rows = {r["incident"]: r for r in report_rows(reports)}
    assert rows["inc-dry"]["state"] == state_label("ESCALATED", True)[0] == "Dry run: nothing sent (ESCALATED)"
    assert rows["inc-closed-dry"]["state"] == state_label("RESOLVED", True)[0]
    assert rows["inc-esc"]["state"] == "ESCALATED"
    assert outcome_summary(list(rows.values())) == "3 incidents: 1 needs a person, 2 finished dry runs"

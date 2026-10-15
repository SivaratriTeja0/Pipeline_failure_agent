"""The Phase 8 live runner's pure parts (no Docker needed): the recorder never stores credentials, fixtures are
redacted, and the change detector sees every difference."""

import base64
import importlib.util
import json
from pathlib import Path

from demo.live_test.run_hero_live import TARGETS, changed, redact_fixture_text

REPO = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("recorder", REPO / "demo" / "live_test" / "recorder.py")
recorder = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(recorder)


def test_recorder_keeps_only_the_username_from_basic_auth():
    password = "PLANTED-pw-not-a-real-secret"
    header = "Basic " + base64.b64encode(f"triage_reader:{password}".encode()).decode()
    assert recorder._who(header) == "triage_reader"
    assert password not in json.dumps(recorder._who(header))


def test_recorder_keeps_only_the_subject_of_a_jwt():
    claims = base64.urlsafe_b64encode(json.dumps({"sub": "triage_writer", "role": "user"}).encode()).decode().rstrip("=")
    assert recorder._who(f"Bearer header.{claims}.signature") == "triage_writer"
    assert recorder._who(None) is None and recorder._who("Bearer opaque") == "bearer"


def test_fixtures_are_scrubbed_and_signed_tokens_redacted():
    text = json.dumps({"file_token": "eyJidW5kbGUiOiJ4In0.sig", "conn": "postgresql://u:PLANTEDpw@db/x"})
    out = redact_fixture_text(text)
    assert "eyJidW5kbGUi" not in out and "PLANTEDpw" not in out and "<REDACTED" in out


def test_change_detector_reports_every_changed_or_missing_task_instance():
    before = {"d/r/load": {"state": "failed", "try_number": 1}, "d/r/extract": {"state": "success", "try_number": 1}}
    after = {"d/r/load": {"state": "success", "try_number": 2}, "d/r/extract": {"state": "success", "try_number": 1},
             "d/r2/new": {"state": "queued", "try_number": 0}}
    assert set(changed(before, after)) == {"d/r/load", "d/r2/new"}
    assert changed(before, before) == {}


def test_pause_prompts_only_when_asked_and_never_prints_a_password(capsys):
    from demo.live_test import run_hero_live as runner

    asked: list[str] = []
    runner.pause(False, "should not appear", prompt=lambda text: asked.append(text) or "")
    assert asked == [] and capsys.readouterr().out == ""
    runner.pause(True, "Show the failed DAG.", prompt=lambda text: asked.append(text) or "")
    assert asked and "Press Enter" in asked[0] and "Show the failed DAG." in capsys.readouterr().out


def test_the_failed_dag_message_says_where_to_look_and_how_to_sign_in():
    from demo.live_test import run_hero_live as runner

    for version, target in TARGETS.items():
        text = runner.failed_dag_message(target, f"{target.project}-airflow-1", "scheduled__2026-01-01T00:00:00+00:00")
        assert "http://127.0.0.1:8080" in text and "triage_live_test" in text and "load" in text
        assert f"docker exec {target.project}-airflow-1 cat" in text  # the command, never the password itself
        assert "do not clear, trigger or mark anything" in text.lower()


def test_both_targets_are_local_and_pinned():
    for target in TARGETS.values():
        compose = (REPO / "demo" / "live_test" / target.compose).read_text(encoding="utf-8")
        assert f"image: apache/airflow:{target.version}" in compose
        assert '"127.0.0.1:8080:8080"' in compose


def test_interactive_password_is_asked_twice_never_echoed_and_must_be_long_enough(capsys):
    from demo.live_test import run_hero_live as runner

    answers = iter(["short", "short", "a-long-enough-pass", "different-pass-123", "a-long-enough-pass",
                    "a-long-enough-pass"])
    password = runner.ask_presenter_password(lambda prompt: next(answers))
    assert password == "a-long-enough-pass"
    out = capsys.readouterr().out
    assert "a-long-enough-pass" not in out and "short" not in out
    assert "at least 12" in out and "do not match" in out


def test_interactive_steps_say_where_to_go_and_never_contain_a_secret():
    from demo.live_test import run_hero_live as runner

    text = runner.interactive_steps_message(TARGETS["2.10.5"], "triage-live-2105-airflow-1",
                                            {s.dag_id: "scheduled__2026-01-01T00:00:00+00:00"
                                             for s in runner.SCENARIOS})
    for expected in ("http://127.0.0.1:8502", "http://127.0.0.1:8080", "presenter", "http://recorder:8099",
                     "env:LIVE_READ_USERNAME", "env:LIVE_READ_PASSWORD", "env:AIRFLOW_WRITE_USERNAME",
                     "env:AIRFLOW_WRITE_PASSWORD", "RETRY_FAILED_TASK", "triage_live_test", "Healthy"):
        assert expected in text, expected
    assert "do not clear, trigger or mark anything" in text.lower()


def test_interactive_mode_supports_only_airflow_2(capsys):
    from demo.live_test import run_hero_live as runner

    assert runner.main(["--airflow", "3.3.2", "--interactive"]) == 2
    assert "Airflow 2.10.5" in capsys.readouterr().err


def test_interactive_session_ends_only_on_done_never_on_a_stray_enter(capsys):
    from demo.live_test import run_hero_live as runner

    typed = iter(["", "", "yes", "  DONE  "])
    asked: list[str] = []
    runner.wait_until_done("Do the steps.", prompt=lambda text: asked.append(text) or next(typed))
    assert len(asked) == 4 and all("done" in text for text in asked)
    assert "Do the steps." in capsys.readouterr().out

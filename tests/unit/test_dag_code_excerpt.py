"""I24 (SPEC Part H): the failing line from the DAG file, as pure logic. Which frame, which file checks, which labels.

The DAG file is untrusted text: decoded as strict UTF-8 and checked with ast.parse only, never imported or run.
"""

import pytest

from core.evidence.dag_code import (
    MAX_EXCERPT_BYTES,
    MAX_EXCERPT_LINES,
    MAX_FILE_BYTES,
    MAX_FILE_LINES,
    MAX_FRAMES,
    DagCodeStatus,
    LineMatch,
    build_excerpt,
    locate,
    parse_tracebacks,
)

DAG = "/opt/airflow/dags/sales_etl.py"


def source(lines: int = 60, at: int = 42, code: str = "cursor.execute(MERGE_SQL)") -> bytes:
    body = [f"x_{i} = {i}" for i in range(1, lines + 1)]
    body[at - 1] = code
    return ("\n".join(body) + "\n").encode("utf-8")


def trace(*frames: tuple[str, int, str, str | None], exc: str = "OperationalError: boom") -> str:
    out = ["[2026-10-09T00:04:09+00:00] ERROR - Task failed with exception", "Traceback (most recent call last):"]
    for filename, line, function, printed in frames:
        out.append(f'  File "{filename}", line {line}, in {function}')
        if printed is not None:
            out += [f"    {printed}", "    " + "^" * len(printed)]
    return "\n".join(out + [exc, "[2026-10-09T00:04:10+00:00] INFO - Marking task as FAILED."]) + "\n"


HERO = trace((DAG, 42, "load", "cursor.execute(MERGE_SQL)"),
             ("/usr/lib/python3/psycopg2/extensions.py", 91, "execute", "raise OperationalError(msg)"))


def excerpt(log: str = HERO, raw: bytes | None = None, **kw):
    return build_excerpt(locate(log, DAG), source() if raw is None else raw, **{"airflow_major": 2, **kw})


# ---------------------------------------------------------------- parsing frames


def test_I24_frames_are_parsed_with_the_printed_line_and_caret_lines_skipped():
    (tb,) = parse_tracebacks(HERO)
    assert [(f.filename, f.lineno, f.function, f.printed_line) for f in tb.frames] == [
        (DAG, 42, "load", "cursor.execute(MERGE_SQL)"),
        ("/usr/lib/python3/psycopg2/extensions.py", 91, "execute", "raise OperationalError(msg)")]


def test_I24_airflow_3_frames_have_no_printed_line():
    (tb,) = parse_tracebacks(trace((DAG, 42, "load", None), ("/x/lib.py", 3, "go", None)))
    assert [f.printed_line for f in tb.frames] == [None, None]


@pytest.mark.parametrize("line", ["0", "-3", "4.5", "abc"])
def test_I24_non_positive_or_non_integer_line_numbers_are_rejected(line):
    log = HERO.replace("line 42,", f"line {line},")
    frames = parse_tracebacks(log)[0].frames
    assert [f.filename for f in frames] == ["/usr/lib/python3/psycopg2/extensions.py"]
    assert locate(log, DAG).frame is None


def test_I24_frames_beyond_the_cap_are_not_parsed():
    many = [("/x/lib.py", i, "f", "pass") for i in range(1, MAX_FRAMES + 50)] + [(DAG, 42, "load", "x")]
    (tb,) = parse_tracebacks(trace(*many))
    assert len(tb.frames) == MAX_FRAMES
    assert all(f.filename != DAG for f in tb.frames)  # the DAG frame was past the cap: never read


def test_I24_no_traceback_gives_no_location():
    assert locate("[x] ERROR - Connection reset by peer\n", DAG) is None


def test_I24_the_first_traceback_with_a_dag_frame_is_used():
    runner = trace(("/airflow/task_runner.py", 117, "_start_by_fork", "ret = args.func(args)"))
    log = runner + HERO
    loc = locate(log, DAG)
    assert loc.frame is not None and loc.frame.lineno == 42


# ---------------------------------------------------------------- which line, and its label


def test_I24_a_deepest_frame_in_a_library_says_where_the_dag_file_called_it():
    code = excerpt()
    assert code.info.status is DagCodeStatus.EXCERPT and code.info.line == 42
    assert "shows where the DAG file called execute in extensions.py" in code.info.label


def test_I24_several_frames_in_the_dag_file_show_the_deepest_and_say_so():
    log = trace((DAG, 10, "run", "load()"), (DAG, 42, "load", "cursor.execute(MERGE_SQL)"))
    code = excerpt(log)
    assert code.info.line == 42 and code.info.dag_frames == 2
    assert "the DAG file appears in 2 frames; this is the deepest" in code.info.label
    assert "called" not in code.info.label  # nothing deeper than the DAG frame


def test_I24_no_frame_in_the_dag_file_gives_no_excerpt_and_the_plain_sentence():
    log = trace(("/opt/airflow/dags/live_test_logic.py", 12, "load", "raise ConnectionResetError()"))
    loc = locate(log, DAG)
    code = build_excerpt(loc, None, airflow_major=2)
    assert code.text is None and code.info.status is DagCodeStatus.NOT_IN_DAG_FILE
    assert code.info.label == ("The failing code is in live_test_logic.py, which Airflow does not show; only the "
                               "DAG's own file can be read.")


# ---------------------------------------------------------------- excerpt window and caps


def test_I24_the_excerpt_is_the_line_plus_five_either_side():
    code = excerpt()
    assert code.info.first_line == 37 and len(code.text.splitlines()) == MAX_EXCERPT_LINES == 11
    assert "cursor.execute(MERGE_SQL)" in code.text and "x_36 =" not in code.text and "x_48 =" not in code.text


def test_I24_the_excerpt_is_clipped_to_the_byte_cap():
    raw = ("\n".join(f"v_{i} = '{'a' * 30} {'b' * 400}'" for i in range(1, 61)) + "\n").encode()
    code = excerpt(raw=raw)
    assert len(code.text.encode("utf-8")) <= MAX_EXCERPT_BYTES


def test_I24_the_window_is_clamped_at_the_start_of_the_file():
    log = HERO.replace("line 42,", "line 2,")
    code = excerpt(log, raw=source(at=2))
    assert code.info.first_line == 1 and len(code.text.splitlines()) == 7


@pytest.mark.parametrize("raw, reason", [
    (b"x = 1\n" * (MAX_FILE_BYTES // 6 + 10), "larger than"),
    (b"\n" * (MAX_FILE_LINES + 1), "more than"),
    (b"x = '\xff\xfe'\n" * 50, "not valid UTF-8"),
    (b"x = 1\n\x00y = 2\n" + b"z = 3\n" * 50, "NUL"),
    (b"def broken(:\n" + b"x = 1\n" * 50, "not parse"),
    (b"x = 1\n" * 20, "past the end"),
], ids=["oversize", "too-many-lines", "not-utf8", "nul-byte", "unparseable", "line-past-end"])
def test_I24_bad_files_are_unavailable_with_the_reason(raw, reason):
    code = excerpt(raw=raw)
    assert code.info.status is DagCodeStatus.UNAVAILABLE and code.text is None
    assert reason in code.info.reason


def test_I24_the_file_is_never_imported_or_run(tmp_path, monkeypatch):
    """A file whose top level would act if executed is only parsed: nothing it says happens."""
    marker = tmp_path / "ran.txt"
    raw = source(code="cursor.execute(MERGE_SQL)").replace(
        b"x_1 = 1", f"open({str(marker)!r}, 'w').write('ran')".encode())
    code = excerpt(raw=raw)
    assert code.info.status is DagCodeStatus.EXCERPT and not marker.exists()


# ---------------------------------------------------------------- version and label


def test_I24_airflow_2_matching_line_says_matches_the_line_python_printed():
    code = excerpt()
    assert code.info.match is LineMatch.MATCHES and "matches the line Python printed" in code.info.label


def test_I24_airflow_2_differing_line_is_labelled_with_the_last_parsed_time():
    from datetime import datetime, timezone
    code = excerpt(raw=source(code="cursor.execute(NEW_SQL)"),
                   last_parsed_at=datetime(2026, 10, 9, 1, 2, tzinfo=timezone.utc))
    assert code.info.match is LineMatch.DIFFERS
    assert ("differs from the line Python printed: the file may have changed since the failure "
            "(Airflow last parsed it at 2026-10-09 01:02 UTC)") in code.info.label


def test_I24_airflow_2_differing_line_without_a_last_parsed_time():
    code = excerpt(raw=source(code="cursor.execute(NEW_SQL)"))
    assert code.info.label.startswith(
        "differs from the line Python printed: the file may have changed since the failure")
    assert "last parsed" not in code.info.label


def test_I24_airflow_3_is_labelled_with_the_stored_version_and_its_warning_never_matches():
    """Live on 3.3.2, editing a function body kept DAG version 1 and replaced its stored source: the label says so."""
    log = trace((DAG, 42, "load", None), ("/usr/lib/python3/psycopg2/extensions.py", 91, "execute", None))
    code = build_excerpt(locate(log, DAG), source(), airflow_major=3, version_number=4)
    assert code.info.match is LineMatch.STORED_VERSION and code.info.version_number == 4
    assert code.info.label.startswith("source stored for DAG version 4; Airflow can replace it when the file changes without a new version, so it may not be the code that failed")
    assert "matches" not in code.info.label and "differ" not in code.info.label  # SPEC Part H


def test_I24_airflow_3_without_a_version_gives_no_excerpt():
    log = trace((DAG, 42, "load", None))
    code = build_excerpt(locate(log, DAG), source(), airflow_major=3, version_number=None)
    assert code.info.status is DagCodeStatus.UNAVAILABLE and code.text is None


@pytest.mark.parametrize("make", [
    lambda: excerpt(),
    lambda: excerpt(raw=source(code="cursor.execute(NEW_SQL)")),
    lambda: build_excerpt(locate(trace((DAG, 42, "load", None)), DAG), source(), airflow_major=3, version_number=2),
])
def test_I24_no_label_says_the_code_ran(make):
    label = make().info.label.lower()
    assert "ran" not in label.split() and "what ran" not in label and "executed" not in label


def test_I24_with_no_dag_frame_the_sentence_names_the_persons_own_file_not_a_library():
    log = trace(("/opt/airflow/dags/live_test_logic.py", 12, "load", "cursor.execute(SQL)"),
                ("/home/airflow/.local/lib/python3.12/site-packages/psycopg2/extensions.py", 91, "execute", "raise"))
    loc = locate(log, DAG)
    assert loc.failing_file == "live_test_logic.py"
    only_libraries = trace(("/usr/lib/python3/psycopg2/extensions.py", 91, "execute", "raise"))
    assert locate(only_libraries, DAG).failing_file == "extensions.py"  # nothing else to name

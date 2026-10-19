"""The failing line from the DAG file (SPEC Part H, I24). Pure logic: no I/O, no clock.

From the failed attempt's log, find the deepest traceback frame in the file that defines the DAG; from that file's text
(read by the adapter, GET only), keep the line and 5 lines either side, scrubbed. The file is treated as untrusted
text: decoded as strict UTF-8 and checked with ast.parse only, never imported or executed. Anything that does not fit
the fixed caps, or cannot be read, gives UNAVAILABLE with the reason (fail closed).

Labels never say the excerpt is the code that ran. Airflow 2 serves the file as it is now, so its line is compared with
the line Python printed in the traceback; Airflow 3 prints no source line and serves the source it stored for the
task instance's DAG version, which Airflow can replace without a new version: labelled with that warning, never
"matches", and always MISMATCHED.
"""

import ast
import posixpath
import re
from datetime import datetime
from enum import Enum

from pydantic import BaseModel, Field

from core.models.base import StrictModel
from security.code_secrets import MOSTLY_SECRET, scrub_code

MAX_FILE_BYTES = 512 * 1024
MAX_FILE_LINES = 10_000
CONTEXT_LINES = 5
MAX_EXCERPT_LINES = 2 * CONTEXT_LINES + 1
MAX_EXCERPT_BYTES = 2_000
MAX_FRAMES = 200
DAG_CODE = "dag_code"  # evidence metadata key holding a DagCodeInfo (adapter-set, machine-readable)

_TRACEBACK_START = re.compile(r"^Traceback \(most recent call last\):\s*$")
_FRAME = re.compile(r'^\s+File "(?P<file>[^"\n]+)", line (?P<line>[^,\s]+), in (?P<function>\S[^\n]*?)\s*$')
_CARETS = re.compile(r"^[\s^~]+$")
# Installed libraries and the Python install itself: not the person's own code.
_LIBRARY_PATH = re.compile(r"/(?:site-packages|dist-packages)/|/lib/python\d|/usr/lib/python|<frozen ")


class DagCodeStatus(str, Enum):
    EXCERPT = "EXCERPT"
    NOT_IN_DAG_FILE = "NOT_IN_DAG_FILE"  # no traceback frame is in the DAG's file: Airflow does not show that code
    UNAVAILABLE = "UNAVAILABLE"


class LineMatch(str, Enum):
    MATCHES = "MATCHES"                # Airflow 2: equal to the line Python printed
    DIFFERS = "DIFFERS"                # Airflow 2: different, the file may have changed (MISMATCHED)
    NOT_COMPARED = "NOT_COMPARED"      # Airflow 2: Python printed no line for that frame (MISMATCHED)
    STORED_VERSION = "STORED_VERSION"  # Airflow 3: the stored source for the TI's DAG version, replaceable (MISMATCHED)


class Frame(BaseModel):
    filename: str
    lineno: int = Field(ge=1)
    function: str
    printed_line: str | None = None


class Traceback(BaseModel):
    frames: list[Frame] = Field(default_factory=list)
    exception: str | None = None


class Location(BaseModel):
    """Where the DAG file appears in the chosen traceback."""

    fileloc: str
    frame: Frame | None = None       # the deepest frame in the DAG's file
    deeper: Frame | None = None      # the frame it called, when deeper frames are in another file
    dag_frames: int = 0
    failing_file: str | None = None  # file name of the deepest frame, when no frame is in the DAG's file


class DagCodeInfo(StrictModel):
    status: DagCodeStatus
    dag_file: str
    label: str
    line: int | None = None
    first_line: int | None = None
    match: LineMatch | None = None
    reason: str | None = None
    failing_file: str | None = None
    dag_frames: int = 0
    version_number: int | None = None
    last_parsed_at: datetime | None = None
    secrets_redacted: int = 0


class DagCode(BaseModel):
    info: DagCodeInfo
    text: str | None = None


class DagSourceRejected(ValueError):
    """The DAG file is outside the caps or cannot be read as Python text; the message is the reason."""


def _same_file(a: str, b: str) -> bool:
    return posixpath.normpath(a.replace("\\", "/")) == posixpath.normpath(b.replace("\\", "/"))


def _base(path: str) -> str:
    return posixpath.basename(path.replace("\\", "/")) or path


def _line_number(text: str) -> int | None:
    """A positive integer, written as digits only; anything else is rejected."""
    return int(text) if text.isascii() and text.isdigit() and int(text) >= 1 else None


def parse_tracebacks(log_text: str, *, max_frames: int = MAX_FRAMES) -> list[Traceback]:
    """Every Python traceback in the log, in order. At most ``max_frames`` frames are parsed per traceback; a frame
    whose line number is not a positive integer is rejected. Caret lines (Python 3.11+) are skipped."""
    lines = log_text.splitlines()
    found: list[Traceback] = []
    i = 0
    while i < len(lines):
        if not _TRACEBACK_START.match(lines[i]):
            i += 1
            continue
        tb = Traceback()
        i += 1
        while i < len(lines):
            line = lines[i]
            frame = _FRAME.match(line)
            if frame:
                i += 1
                printed = None
                if i < len(lines) and lines[i][:1].isspace() and not _FRAME.match(lines[i]) \
                        and not _CARETS.match(lines[i]):
                    printed = lines[i].strip()
                    i += 1
                while i < len(lines) and lines[i].strip() and _CARETS.match(lines[i]):
                    i += 1
                number = _line_number(frame.group("line"))
                if number is not None and len(tb.frames) < max_frames:
                    tb.frames.append(Frame(filename=frame.group("file"), lineno=number,
                                           function=frame.group("function"), printed_line=printed))
                continue
            if line[:1].isspace() or not line.strip():
                i += 1
                continue
            tb.exception = line.strip()
            i += 1
            break
        found.append(tb)
    return found


def locate(log_text: str, fileloc: str) -> Location | None:
    """The first traceback with a frame in the DAG's file (else the first traceback), and where the DAG file is in
    it. None when the log has no traceback."""
    tracebacks = parse_tracebacks(log_text)
    if not tracebacks:
        return None
    chosen = next((tb for tb in tracebacks if any(_same_file(f.filename, fileloc) for f in tb.frames)), tracebacks[0])
    in_dag = [n for n, f in enumerate(chosen.frames) if _same_file(f.filename, fileloc)]
    if not in_dag:
        # Name the person's own code: the deepest frame outside installed libraries, else the deepest frame.
        own = [f for f in chosen.frames if not _LIBRARY_PATH.search(f.filename.replace("\\", "/"))]
        deepest = (own or chosen.frames or [None])[-1]
        return Location(fileloc=fileloc, failing_file=_base(deepest.filename) if deepest else None)
    last = in_dag[-1]
    deeper = chosen.frames[last + 1] if last + 1 < len(chosen.frames) else None
    return Location(fileloc=fileloc, frame=chosen.frames[last], deeper=deeper, dag_frames=len(in_dag))


def check_source(raw: bytes) -> list[str]:
    """The file's lines, or DagSourceRejected with the reason. Parsed with ast.parse only: never imported or run."""
    if len(raw) > MAX_FILE_BYTES:
        raise DagSourceRejected(f"the DAG file is larger than {MAX_FILE_BYTES // 1024} KB")
    if b"\x00" in raw:
        raise DagSourceRejected("the DAG file contains NUL bytes")
    try:
        text = raw.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise DagSourceRejected("the DAG file is not valid UTF-8") from exc
    lines = text.splitlines()
    if len(lines) > MAX_FILE_LINES:
        raise DagSourceRejected(f"the DAG file has more than {MAX_FILE_LINES:,} lines")
    try:
        ast.parse(text)
    except (SyntaxError, ValueError, RecursionError, MemoryError) as exc:
        raise DagSourceRejected("Python's parser does not parse the DAG file") from exc
    return lines


def _clip(text: str) -> str:
    """Keep the excerpt within MAX_EXCERPT_BYTES by cutting long lines; no line is dropped."""
    if len(text.encode("utf-8")) <= MAX_EXCERPT_BYTES:
        return text
    lines = text.splitlines()
    budget = MAX_EXCERPT_BYTES // len(lines) - len(" ...\n")
    out = []
    for line in lines:
        encoded = line.encode("utf-8")
        out.append(line if len(encoded) <= budget else encoded[:budget].decode("utf-8", errors="ignore") + " ...")
    return "\n".join(out) + "\n"


def not_in_dag_file_sentence(failing_file: str | None) -> str:
    where = failing_file or "a file the traceback names"
    return f"The failing code is in {where}, which Airflow does not show; only the DAG's own file can be read."


def _unavailable(loc: Location, reason: str, **kw) -> DagCode:
    return DagCode(info=DagCodeInfo(status=DagCodeStatus.UNAVAILABLE, dag_file=_base(loc.fileloc),
                                    label=f"No excerpt: {reason}.", reason=reason,
                                    line=loc.frame.lineno if loc.frame else None, dag_frames=loc.dag_frames, **kw))


def build_excerpt(loc: Location, raw: bytes | None, *, airflow_major: int, version_number: int | None = None,
                  last_parsed_at: datetime | None = None, read_error: str | None = None) -> DagCode:
    """The excerpt and its label, or why there is none. ``raw`` is the file as Airflow served it (None when it was
    not read); ``read_error`` says why it could not be read."""
    if loc.frame is None:
        return DagCode(info=DagCodeInfo(status=DagCodeStatus.NOT_IN_DAG_FILE, dag_file=_base(loc.fileloc),
                                        label=not_in_dag_file_sentence(loc.failing_file),
                                        failing_file=loc.failing_file))
    versioned = {"version_number": version_number} if airflow_major >= 3 else {"last_parsed_at": last_parsed_at}
    if airflow_major >= 3 and version_number is None:
        return _unavailable(loc, "the DAG version recorded on the failed task instance could not be read")
    if raw is None:
        return _unavailable(loc, read_error or "the DAG file could not be read", **versioned)
    try:
        lines = check_source(raw)
    except DagSourceRejected as exc:
        return _unavailable(loc, str(exc), **versioned)
    at = loc.frame.lineno
    if at > len(lines):
        return _unavailable(loc, "the frame's line number is past the end of the DAG file", **versioned)

    if airflow_major >= 3:
        match = LineMatch.STORED_VERSION
        # Airflow 3 can replace a version's stored source when the file changes without a new version (seen live on
        # 3.3.2), and prints no source line to compare with: never presented as the code that failed (MISMATCHED).
        parts = [f"source stored for DAG version {version_number}; Airflow can replace it when the file changes "
                 "without a new version, so it may differ from the code that failed"]
    elif loc.frame.printed_line is None:
        match = LineMatch.NOT_COMPARED
        parts = ["Python printed no line to compare with: the file may have changed since the failure"]
    elif lines[at - 1].strip() == loc.frame.printed_line.strip():
        match = LineMatch.MATCHES
        parts = ["matches the line Python printed"]
    else:
        match = LineMatch.DIFFERS
        parsed = (f" (Airflow last parsed it at {last_parsed_at:%Y-%m-%d %H:%M} UTC)"
                  if last_parsed_at is not None else "")
        parts = [f"differs from the line Python printed: the file may have changed since the failure{parsed}"]
    if loc.dag_frames > 1:
        parts.append(f"the DAG file appears in {loc.dag_frames} frames; this is the deepest")
    if loc.deeper is not None:
        parts.append(f"shows where the DAG file called {loc.deeper.function} in {_base(loc.deeper.filename)}")

    first = max(1, at - CONTEXT_LINES)
    window = lines[first - 1:min(len(lines), at + CONTEXT_LINES)]
    scrubbed = scrub_code("\n".join(window) + "\n")
    if scrubbed.secret_fraction > MOSTLY_SECRET:
        return _unavailable(loc, "the excerpt is mostly secret", **versioned)
    info = DagCodeInfo(status=DagCodeStatus.EXCERPT, dag_file=_base(loc.fileloc), label="; ".join(parts), line=at,
                       first_line=first, match=match, dag_frames=loc.dag_frames,
                       secrets_redacted=sum(scrubbed.findings.values()), **versioned)
    return DagCode(info=info, text=_clip(scrubbed.text))

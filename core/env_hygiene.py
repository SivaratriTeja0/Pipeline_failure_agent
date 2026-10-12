"""Startup warnings about the local .env file (Phase 8, Y2). Names and problems only; values are never returned.

- world-readable: on POSIX, a .env readable by every user on the machine (``chmod 600 .env`` fixes it). Windows
  file modes do not reflect ACLs, so this check is skipped there.
- placeholder values: a value that is clearly a template left unfilled (``changeme``, ``<...>``, ``your-...``,
  ``TODO``, ``xxx``); the setting looks configured but cannot work.
- unknown names: a variable that does not appear in .env.example is never read by the application, so the
  setting it was meant to change is silently unreachable (usually a typo).
"""

import os
import re
import stat
from pathlib import Path

_PLACEHOLDER = re.compile(r"(?i)^(?:changeme|change-me|todo|tbd|xxx+|\*+|<[^>]*>|your[-_].*|replace[-_]?me.*|"
                          r"\.\.\.|placeholder|example)$")
_ASSIGNMENT = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$")


def _parse(path: Path) -> list[tuple[str, str]]:
    pairs = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        match = _ASSIGNMENT.match(line)
        if not match or line.lstrip().startswith("#"):
            continue
        value = match.group(2).strip()
        if value[:1] in "\"'" and value[-1:] == value[:1] and len(value) >= 2:
            value = value[1:-1]
        else:
            value = value.split(" #", 1)[0].strip()
        pairs.append((match.group(1), value))
    return pairs


def env_file_warnings(path: Path, example: Path | None = None, *, mode: int | None = None,
                      posix: bool | None = None) -> list[str]:
    """Problems with ``path`` (a .env file). ``example`` defaults to .env.example next to it."""
    warnings: list[str] = []
    if not path.is_file():
        return warnings
    is_posix = os.name == "posix" if posix is None else posix
    file_mode = path.stat().st_mode if mode is None else mode
    if is_posix and file_mode & (stat.S_IROTH | stat.S_IWOTH):
        warnings.append(f"{path.name} is readable by every user on this machine; run: chmod 600 {path.name}")
    pairs = _parse(path)
    for name, value in pairs:
        if value and _PLACEHOLDER.match(value):
            warnings.append(f"{name} in {path.name} still holds a placeholder value; set a real value or remove it")
    example = example or path.with_name(".env.example")
    if example.is_file():
        known = {name for name, _ in _parse(example)}
        for name, _ in pairs:
            if name not in known:
                warnings.append(f"{name} in {path.name} is not a setting this application reads (not in "
                                f"{example.name}); check the spelling")
    return warnings

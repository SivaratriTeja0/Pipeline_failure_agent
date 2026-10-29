"""The company name in the UI is one setting: frontend/brand.py BRAND_NAME (the owner's decision, 2026-10-29: keep
Feuji). Every place the UI shows the name reads it from there, and it is escaped wherever it goes into markup."""

import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "frontend"))
import brand  # noqa: E402


def test_the_name_is_written_once_in_the_ui_code():
    hits = [(path.name, n) for path in sorted((REPO / "frontend").glob("*.py"))
            for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
            if re.search("feuji", line, re.IGNORECASE)]
    assert hits == [("brand.py", next(n for n, line in enumerate(
        (REPO / "frontend" / "brand.py").read_text(encoding="utf-8").splitlines(), 1)
        if line.startswith("BRAND_NAME =")))]
    assert brand.BRAND_NAME == "Feuji"


def test_logo_text_and_footer_follow_the_setting(monkeypatch):
    monkeypatch.setattr(brand, "BRAND_NAME", "Acme <b>&")
    assert brand.logo_alt() == "Acme &lt;b&gt;&amp; logo"
    assert brand.wordmark() == "acme &lt;b&gt;&amp;"
    assert brand.footer().startswith("© Acme &lt;b&gt;&amp; · Pipeline Failure Triage Agent")
    assert "<b>" not in brand.logo_alt() + brand.wordmark() + brand.footer()


def test_the_app_uses_the_setting_for_logo_and_footer():
    source = (REPO / "frontend" / "streamlit_app.py").read_text(encoding="utf-8")
    assert "brand.logo_alt()" in source and "brand.wordmark()" in source and "brand.footer()" in source

"""The company name shown in the UI: one setting, read by the logo and the footer. The logo image itself is
frontend/assets/logo.png (or logo.svg); without one, a round badge shows the name. Presentation only."""

import html

BRAND_NAME = "Feuji"
APP_TITLE = "Pipeline Failure Triage Agent"


def logo_alt() -> str:
    return html.escape(f"{BRAND_NAME} logo")


def wordmark() -> str:
    return html.escape(BRAND_NAME.lower())


def footer() -> str:
    return html.escape(f"© {BRAND_NAME} · {APP_TITLE} · Investigation is read-only; "
                       "every recovery needs explicit human approval.")

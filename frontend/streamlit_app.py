"""Streamlit UI (spec Part P):  streamlit run frontend/streamlit_app.py

Talks only to the API (TRIAGE_API_URL, default http://localhost:8000) as the signed-in principal
(bearer token, or a demo principal when the API runs the demo auth provider). The UI never decides
anything: Approve/Reject are shown only to permitted principals, and the API enforces it regardless.
"""

import base64
import html
import json
import logging
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ui_kit as ui  # noqa: E402
from api_client import ApiError, TriageApi, version_warning  # noqa: E402
from check_view import CHECK_CAVEAT_TEXT, check_caveat_line, declared_check_rows  # noqa: E402
from report_export import (failing_code_line, incident_markdown, outcome_summary, report_rows,  # noqa: E402
                           reports_csv, reports_markdown)
from status_view import (DRY_RUN_HINT, chain_result_text, incident_badges, resolved_count,  # noqa: E402
                         split_attention)
from glossary import GLOSSARY, SIDEBAR_ORDER, explain  # noqa: E402
from airflow_roles import READ_ROLE, WRITE_WARNING, write_role  # noqa: E402
from forwarding import browser_address, startup_line, unlisted_forwarding_warning  # noqa: E402
import brand  # noqa: E402
import approval_view  # noqa: E402
import connection_delete  # noqa: E402
import page_access  # noqa: E402

PAGES = ["Overview", "Connect a platform", "Failed Runs", "Pipelines", "Register Pipeline", "Incident Details",
         "Approvals Queue", "Evidence Explorer", "Audit Log", "Reports", "Diagnosis Quality", "Settings", "Limits",
         "Users", "Run Triage"]
# How a page is named in the sidebar. Run Triage (a raw failure payload) is the advanced route: for Airflow, the way
# in is Connect a platform, then Failed Runs. Its key stays "Run Triage" so links (?page=Run+Triage) keep working.
PAGE_LABELS = {"Run Triage": "Advanced: paste a failure"}
_ui_log = logging.getLogger("triage.ui")  # Streamlit prints these on the UI server's console
DEMO_PRINCIPALS = ["demo-engineer", "demo-approver-2", "demo-viewer", "demo-admin", "demo-agent"]
API_URL = os.environ.get("TRIAGE_API_URL", "http://localhost:8000")
HERO_FAILURE = {"dag_id": "sales_etl", "dag_run_id": "scheduled__2026-10-08T00:00:00+00:00", "task_id": "load",
                "try_number": 1, "state": "failed", "end_date": "2026-10-09T00:04:10+00:00",
                "exception": "psycopg2.OperationalError: Connection reset by peer"}


# ----------------------------------------------------------------------------- session / client


def client() -> TriageApi:
    return TriageApi(API_URL, token=st.session_state.get("token") or None,
                     demo_principal=st.session_state.get("demo_principal") or None)


def sign_out_locally(notice: str | None = None) -> None:
    for key in ("token", "me", "session_expires_at", "must_change_password"):
        st.session_state.pop(key, None)
    if notice:
        st.session_state["auth_notice"] = notice


def unreachable_text(exc: Exception) -> str:
    """The API itself cannot be reached: only the person who runs the agent can fix that."""
    return (f"The agent's server cannot be reached at {API_URL} ({type(exc).__name__}). If it keeps happening, ask "
            "the person who runs this agent.")


def call(fn, *args: Any) -> Any:
    try:
        return fn(*args)
    except ApiError as exc:
        if exc.status == 401 and st.session_state.get("token"):
            # The session expired or was revoked: back to the sign-in page instead of a wall of 401s.
            sign_out_locally("Your session expired or was revoked. Please sign in again.")
            st.rerun()
        st.error(exc.describe(API_URL))
    except Exception as exc:  # network errors: show, never crash the page
        st.error(unreachable_text(exc))
    return None


def banner_chips(health: dict[str, Any]) -> list[tuple[str, str, str]]:
    """The active mode banners (spec Part P) as (label, explanation, level) chips."""
    b = health.get("banners", {})
    chips: list[tuple[str, str, str]] = []
    if b.get("execution_mode") == "LIVE" and b.get("healing_enabled") and not b.get("halted"):
        target = "the FAKE AIRFLOW (DEMO)" if b.get("fake_airflow") else "Airflow"
        chips.append(("LIVE EXECUTION", f"Approving a plan clears real task instances in {target}.", "danger"))
    if b.get("halted"):
        chips.append(("HEALING HALTED", "Halted by an administrator; every pending plan is blocked.", "danger"))
    if b.get("llm_mode") == "MOCK":
        chips.append(("llm_mode=MOCK", "Scripted mock LLM output; diagnostic accuracy is not validated.", "warn"))
    if b.get("demo_mode"):
        chips.append(("DEMO MODE", "Demo principals and demo data.", "warn"))
    if b.get("fake_airflow"):
        chips.append(("FAKE AIRFLOW (DEMO)", "Evidence and actions target an in-process fake Airflow.", "warn"))
    if b.get("demo_clock"):
        chips.append(("DEMO CLOCK", "Time starts at the demo scenario's 'now' so fixture timestamps line up.", "warn"))
    if b.get("dry_run"):
        chips.append(("DRY_RUN", "Approved plans are recorded as 'would have cleared'; nothing is dispatched.", "info"))
    chips.append(("State-only verification", "A task reaching success does not prove the data is correct.", "note"))
    return chips


def chip_html(chips: list[tuple[str, str, str]]) -> str:
    return "".join(f'<span class="tr-chip tr-{level}" title="{html.escape(text)}">{html.escape(label)}</span>'
                   for label, text, level in chips)


def banners(health: dict[str, Any]) -> None:
    """Persistent mode banners (spec Part P), rendered as one compact ribbon fixed to the bottom of every page
    after sign-in. Each chip shows a short label; hovering shows the full explanation. (The sign-in page shows
    the same chips inside its card instead.)"""
    items = chip_html(banner_chips(health))
    st.markdown(_RIBBON_CSS + f'<div class="triage-ribbon" role="status">{items}</div>', unsafe_allow_html=True)


# The ribbon is anchored to the bottom-RIGHT and sized to its chips, so the sidebar (left) never covers it.
# While the sidebar is open its width is reserved; chips wrap onto a second line instead of sliding underneath.
_RIBBON_CSS = """<style>
.triage-ribbon{position:fixed;right:12px;bottom:8px;left:auto;z-index:1000010;display:flex;flex-wrap:wrap;
  justify-content:flex-end;gap:6px;align-items:center;padding:4px 8px;font-size:12px;line-height:18px;
  max-width:calc(100vw - 24px);border-radius:10px;
  background:rgba(250,250,252,.96);border:1px solid rgba(128,128,128,.3);box-shadow:0 1px 4px rgba(0,0,0,.12)}
body:has(section[data-testid="stSidebar"][aria-expanded="true"]) .triage-ribbon{
  max-width:calc(100vw - var(--sidebar-width, 21rem) - 36px)}
@media (max-width: 640px){.triage-ribbon{right:4px;bottom:4px;max-width:calc(100vw - 8px)}}
@media (prefers-color-scheme: dark){.triage-ribbon{background:rgba(20,22,28,.96)}}
.tr-chip{padding:1px 8px;border-radius:9px;white-space:nowrap;cursor:help;border:1px solid transparent}
.tr-danger{background:#c62828;color:#fff;font-weight:600}
.tr-warn{background:rgba(245,166,35,.18);color:#8a5a00;border-color:rgba(245,166,35,.6)}
.tr-info{background:rgba(33,150,243,.15);color:#0d47a1;border-color:rgba(33,150,243,.5)}
.tr-note{color:#666;border-color:rgba(128,128,128,.4)}
@media (prefers-color-scheme: dark){.tr-warn{color:#ffd27a}.tr-info{color:#90caf9}.tr-note{color:#aaa}}
[data-testid="stMainBlockContainer"],.block-container{padding-bottom:4rem}
</style>"""


# ----------------------------------------------------------------------------- sidebar (branding + navigation)

APP_TITLE = brand.APP_TITLE
BRAND = "#F15A22"  # the brand orange
LOGO_FILES = [Path(__file__).resolve().parent / "assets" / name for name in ("logo.png", "logo.svg")]
PAGE_ICONS = {"Overview": "home", "Connect a platform": "link", "Failed Runs": "running_with_errors", "Pipelines": "database", "Register Pipeline": "add", "Run Triage": "play_arrow",
              "Incident Details": "description", "Approvals Queue": "task_alt", "Evidence Explorer": "search",
              "Audit Log": "schedule", "Reports": "bar_chart", "Diagnosis Quality": "rate_review", "Settings": "settings",
              "Users": "group", "Limits": "speed"}

_SIDEBAR_CSS = """<style>
section[data-testid="stSidebar"]{background:#fff;
  background-image:radial-gradient(circle at 105% -5%, rgba(241,90,34,.16) 0 90px, rgba(241,90,34,.07) 91px 150px,
  transparent 151px);border-right:1px solid #f0e6e0}
.tr-brand{display:flex;flex-direction:column;gap:10px;margin:-8px 0 14px}
.tr-logo{width:64px;height:64px;border-radius:50%;background:#F15A22;color:#fff;display:flex;align-items:center;
  justify-content:center;font:700 19px/1 "Trebuchet MS",Arial,sans-serif;letter-spacing:.5px;
  box-shadow:0 2px 6px rgba(241,90,34,.35)}
.tr-logo-img{width:64px;height:64px;object-fit:contain}
.tr-title{font-size:22px;font-weight:700;line-height:1.2;color:#1f2430}
.tr-user{display:flex;gap:10px;align-items:center;padding:10px;border:1px solid #f1e7e2;border-radius:12px;
  background:#fffaf7;margin-bottom:10px}
.tr-avatar{flex:0 0 36px;height:36px;border-radius:50%;background:#e9eaee;color:#3a3f4b;display:flex;
  align-items:center;justify-content:center;font-weight:700}
.tr-user-name{font-size:14px;color:#1f2430}.tr-user-meta{font-size:11px;color:#7a7f8a;line-height:1.35}
section[data-testid="stSidebar"] .stButton button{border:1.5px solid #F15A22;color:#F15A22;background:#fff;
  border-radius:10px;font-weight:600}
section[data-testid="stSidebar"] .stButton button:hover{background:#fff3ed;color:#d94c18;border-color:#d94c18}
section[data-testid="stSidebar"] [data-testid="stElementContainer"]:has([data-testid="stRadio"]),
section[data-testid="stSidebar"] [data-testid="stRadio"],
section[data-testid="stSidebar"] [data-testid="stRadio"] > div{width:100%}
section[data-testid="stSidebar"] [data-testid="stRadioOption"] span[role="img"]{line-height:20px}
section[data-testid="stSidebar"] [data-testid="stRadioOption"] p{line-height:20px}
section[data-testid="stSidebar"] [data-testid="stRadioGroup"]{gap:6px;width:100%}
section[data-testid="stSidebar"] [data-testid="stRadioGroup"] > div{width:100%}
section[data-testid="stSidebar"] [data-testid="stRadioOption"] > div{display:flex;align-items:center;width:100%}
section[data-testid="stSidebar"] [data-testid="stRadioOption"] p{margin:0;display:flex;align-items:center}
section[data-testid="stSidebar"] [data-testid="stRadioOption"]{width:100%;margin:0;padding:8px 12px;border-radius:10px;
  border:1px solid #f0ebe8;background:#fff;box-shadow:0 1px 2px rgba(0,0,0,.05);cursor:pointer;
  transition:background .15s,border-color .15s}
section[data-testid="stSidebar"] [data-testid="stRadioOption"]:hover{border-color:#f7c4ad;background:#fffaf7}
section[data-testid="stSidebar"] [data-testid="stRadioOption"] > div > div:not([data-testid="stMarkdownContainer"]){
  display:none}
section[data-testid="stSidebar"] [data-testid="stRadioOption"] p{font-size:14px;color:#2b303b}
section[data-testid="stSidebar"] [data-testid="stRadioOption"] span[role="img"]{color:#F15A22;margin-right:10px;
  font-size:20px}
section[data-testid="stSidebar"] [data-testid="stRadioOption"][data-selected="true"]{background:#fff1ea;
  border-color:#F15A22;box-shadow:inset 3px 0 0 #F15A22}
section[data-testid="stSidebar"] [data-testid="stRadioOption"][data-selected="true"] p{color:#d94c18;font-weight:600}
</style>"""


def _logo_html(css_class: str = "tr-logo-img") -> str:
    for path in LOGO_FILES:
        if path.is_file():
            mime = "image/svg+xml" if path.suffix == ".svg" else "image/png"
            data = base64.b64encode(path.read_bytes()).decode()
            return f'<img class="{css_class}" alt="{brand.logo_alt()}" src="data:{mime};base64,{data}">'
    return f'<div class="tr-logo" aria-label="{brand.wordmark()}">{brand.wordmark()}</div>'


def sidebar_brand() -> None:
    st.sidebar.markdown(_SIDEBAR_CSS + f'<div class="tr-brand">{_logo_html()}'
                        f'<div class="tr-title">{APP_TITLE}</div></div>', unsafe_allow_html=True)


def signed_in_block() -> None:
    me = st.session_state.get("me") or {}
    name = me.get("principal_id", "?")
    meta = f"{me.get('principal_type', '?')} · {', '.join(me.get('roles', [])) or 'no roles'}"
    session = (f"session until {st.session_state['session_expires_at'][11:16]} UTC"
               if st.session_state.get("session_expires_at") else "signed in with an API token")
    st.sidebar.markdown(
        f'<div class="tr-user"><div class="tr-avatar">{html.escape(name[:1].upper())}</div><div>'
        f'<div class="tr-user-name">Signed in as <b>{html.escape(name)}</b></div>'
        f'<div class="tr-user-meta">{html.escape(meta)}<br>{html.escape(session)}</div></div></div>',
        unsafe_allow_html=True)
    if st.sidebar.button("Sign out", icon=":material/logout:"):
        try:
            client().post("/auth/logout", {})
        except Exception as exc:  # signing out locally must work even if the API is unreachable
            st.session_state["auth_notice"] = f"Signed out locally (server sign-out failed: {type(exc).__name__})."
        sign_out_locally(st.session_state.get("auth_notice") or "You have signed out.")
        st.rerun()


def _me_for_pages() -> dict[str, Any] | None:
    """GET /me for the page list; None (read pages only) when it cannot be read. Never shows an error itself."""
    try:
        return client().get("/me")
    except Exception:  # noqa: BLE001 - unreadable roles: fail closed to the read pages
        return None


def sidebar(health: dict[str, Any]) -> str:
    sidebar_brand()
    if health.get("banners", {}).get("auth_provider") == "demo":
        st.session_state["demo_principal"] = st.sidebar.selectbox("Demo principal (DEMO MODE)", DEMO_PRINCIPALS)
    else:
        signed_in_block()
    params = st.query_params
    if st.session_state.get("nav") not in PAGES:
        default = params.get("page", "Overview")
        st.session_state["nav"] = default if default in PAGES else "Overview"
    # SPEC Part P, pages by role: only the pages this principal's roles can use (presentation only; the API
    # enforces every role). A link or button to another page opens Overview with a note.
    visible = page_access.visible_pages(_me_for_pages(), PAGES)
    target, note = page_access.resolve(st.session_state["nav"], visible)
    if target != st.session_state["nav"]:
        st.session_state["nav"] = target
        if note:
            st.session_state["page_note"] = note
    page = st.sidebar.radio("Page", visible, key="nav",
                            format_func=lambda p: f":material/{PAGE_ICONS[p]}: {PAGE_LABELS.get(p, p)}")
    with st.sidebar.expander("What do these words mean?", icon=":material/menu_book:"):
        st.markdown("\n".join(f"- **{term.replace('[', '&#91;')}**: {GLOSSARY[term]}" for term in SIDEBAR_ORDER))
    if params.get("incident"):
        st.session_state.setdefault("incident_id", params.get("incident"))
    return page


# ----------------------------------------------------------------------------- sign-in


_LOGIN_CSS = """<style>
section[data-testid="stSidebar"],[data-testid="stSidebarCollapsedControl"],[data-testid="collapsedControl"]{display:none}
[data-testid="stAppViewContainer"]{background:
  radial-gradient(circle at 6% 10%, rgba(241,90,34,.10), transparent 30%),
  radial-gradient(circle at 96% 92%, rgba(241,90,34,.08), transparent 28%),
  linear-gradient(135deg,#fff4ed 0%,#fffaf7 50%,#ffffff 100%)}
[data-testid="stHeader"]{background:transparent}
[data-testid="stMainBlockContainer"]{max-width:1120px;padding-top:5vh;padding-bottom:2rem}
/* the unified panel */
.st-key-login_shell{background:#fff;border:1px solid #f2e6df;border-radius:24px;padding:12px;
  box-shadow:0 24px 60px rgba(241,90,34,.12),0 2px 8px rgba(0,0,0,.04)}
.st-key-login_shell [data-testid="stHorizontalBlock"]{align-items:stretch;gap:12px}
.st-key-login_shell [data-testid="stLayoutWrapper"]:has(> .st-key-login_hero){flex:1 1 auto}
.st-key-login_hero{height:100%;border-radius:18px;padding:34px 34px 26px;position:relative;overflow:hidden;
  background:radial-gradient(circle at 85% 18%, rgba(255,255,255,.75), transparent 34%),
  linear-gradient(150deg,#ffe9dd 0%,#fff3ec 55%,#fff9f5 100%)}
.st-key-login_hero::before{content:"";position:absolute;inset:0;pointer-events:none;opacity:.55;
  background-image:radial-gradient(rgba(241,90,34,.18) 1px, transparent 1.2px);background-size:18px 18px;
  -webkit-mask-image:linear-gradient(180deg,#000 0%,transparent 70%);mask-image:linear-gradient(180deg,#000,transparent 70%)}
.tr-hero{position:relative}
.tr-hero-top{display:flex;align-items:center;gap:12px;margin-bottom:22px}
.tr-hero-logo{width:56px;height:56px;display:block}
.tr-hero-brand{font-size:13px;font-weight:700;letter-spacing:.12em;color:#d94c18;text-transform:uppercase}
.tr-hero h1{font-size:34px;line-height:1.12;font-weight:800;color:#1d2340;margin:0 0 12px;padding:0;max-width:62%}
.tr-hero-tag{font-size:15px;color:#3c4257;line-height:1.55;margin:0;max-width:60%}
.tr-illustration{position:absolute;right:-12px;top:66px;width:46%;max-width:300px}
.tr-features{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin-top:34px}
.tr-feature{background:rgba(255,255,255,.85);border:1px solid #f6d9ca;border-radius:14px;padding:12px 6px 10px;
  text-align:center;font-size:12px;font-weight:600;color:#3c4257;line-height:1.3;
  box-shadow:0 2px 8px rgba(241,90,34,.06)}
.tr-feature-icon{display:block;margin:0 auto 6px;color:#F15A22;font-family:"Material Symbols Rounded";font-size:24px;
  line-height:24px}
.tr-trust{display:flex;flex-wrap:wrap;gap:8px;margin-top:18px}
.tr-trust span{display:inline-flex;align-items:center;gap:6px;font-size:12px;color:#5a4a42;background:#fff;
  border:1px solid #f3dccf;border-radius:999px;padding:4px 10px}
.tr-trust i{font-style:normal;font-family:"Material Symbols Rounded";font-size:16px;color:#2e9d5b}
/* the form side */
.st-key-login_card{padding:30px 30px 14px}
.tr-eyebrow{font-size:12px;font-weight:700;letter-spacing:.12em;text-transform:uppercase;color:#F15A22;margin:0}
.st-key-login_card h2{font-size:30px;font-weight:800;color:#1d2340;padding:2px 0 0;margin:0}
div .tr-login-sub{color:#6b7185;font-size:14px !important;margin:0 0 4px}
.tr-env{display:flex;flex-wrap:wrap;align-items:center;gap:6px;margin:0 0 6px;font-size:11px}
.tr-env b{color:#8a8fa0;font-weight:600;letter-spacing:.06em;text-transform:uppercase;margin-right:2px}
.tr-env .tr-chip{padding:1px 8px;border-radius:9px;white-space:nowrap;cursor:help;border:1px solid transparent}
.tr-env .tr-danger{background:#c62828;color:#fff;font-weight:700}
.tr-env .tr-warn{background:rgba(245,166,35,.16);color:#8a5a00;border-color:rgba(245,166,35,.55)}
.tr-env .tr-info{background:rgba(33,150,243,.12);color:#0d47a1;border-color:rgba(33,150,243,.45)}
.tr-env .tr-note{color:#6b7185;border-color:rgba(128,128,128,.35)}
.st-key-login_card [data-testid="stForm"]{border:none;padding:0}
.st-key-login_card [data-baseweb="input"]{background:#fff;border:1px solid #e4dfdc;border-radius:10px}
.st-key-login_card [data-baseweb="input"]:focus-within{border-color:#F15A22;box-shadow:0 0 0 3px rgba(241,90,34,.12)}
.st-key-login_card [data-baseweb="input"] > div,.st-key-login_card [data-baseweb="base-input"],
.st-key-login_card input{background:#fff !important}
.st-key-login_card [data-testid="stFormSubmitButton"] button{border-radius:10px;height:46px;font-weight:700;
  box-shadow:0 8px 18px rgba(241,90,34,.28)}
.st-key-forgot_password{display:flex !important;justify-content:flex-end !important;width:100% !important;
  margin-top:-6px}
.st-key-forgot_password .stButton{display:flex;justify-content:flex-end;width:100%}
.st-key-forgot_password button{color:#F15A22;font-weight:600;padding:0;min-height:0;width:auto !important;margin-left:auto}
.st-key-token_toggle button{background:#fff;border:1px solid #e4dfdc;color:#1f2430;border-radius:10px;height:44px;
  font-weight:600;width:100%}
.st-key-token_toggle button:hover{border-color:#F15A22;color:#F15A22}
.tr-or{display:flex;align-items:center;gap:12px;color:#8a8fa0;font-size:12px;margin:0 0 4px}
.tr-or::before,.tr-or::after{content:"";flex:1;height:1px;background:#ece7e4}
div .tr-login-foot{text-align:center;color:#6b7185;font-size:13px !important;margin:4px 0 0}
div .tr-page-foot{text-align:center;color:#9a9fae;font-size:12px !important;margin-top:16px}
@media (max-width: 900px){.tr-illustration{display:none}.tr-hero h1,.tr-hero-tag{max-width:100%}
  .tr-features{grid-template-columns:repeat(2,minmax(0,1fr))}}
</style>"""

# Simple isometric-style illustration (inline SVG, no external assets): a monitor showing a failing trend with a
# warning sign, a cloud, and two stacked servers in brand orange.
_ILLUSTRATION = """<svg class="tr-illustration" viewBox="0 0 400 330" role="img" aria-label="Pipeline monitoring">
 <defs>
  <linearGradient id="trO" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#ff8a4c"/>
   <stop offset="1" stop-color="#f15a22"/></linearGradient>
  <linearGradient id="trS" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#2b3550"/>
   <stop offset="1" stop-color="#1d2340"/></linearGradient>
 </defs>
 <ellipse cx="205" cy="292" rx="165" ry="26" fill="#f15a22" opacity=".08"/>
 <path d="M120 70 L200 40 M200 40 L270 62 M270 62 L330 120" stroke="#f3c2ab" stroke-width="1.5" fill="none"
  stroke-dasharray="4 4"/>
 <circle cx="200" cy="40" r="7" fill="url(#trO)"/>
 <g transform="translate(255 52)"><path d="M10 24 a12 12 0 0 1 4-23 a16 16 0 0 1 30 4 a10 10 0 0 1 2 19z"
  fill="#5b7bd5"/><circle cx="26" cy="15" r="4" fill="#ff8a4c"/></g>
 <g transform="translate(330 112)"><path d="M6 18 a9 9 0 0 1 3-17 a12 12 0 0 1 22 3 a8 8 0 0 1 1 14z"
  fill="#ffffff"/></g>
 <rect x="112" y="92" width="190" height="136" rx="12" fill="#ffffff"/>
 <rect x="122" y="102" width="170" height="112" rx="6" fill="url(#trS)"/>
 <path d="M140 160 L165 140 L190 152 L215 122" stroke="#ff8a4c" stroke-width="2" fill="none" opacity=".7"/>
 <rect x="142" y="178" width="14" height="26" rx="2" fill="#f15a22"/>
 <rect x="162" y="168" width="14" height="36" rx="2" fill="#f15a22"/>
 <rect x="182" y="156" width="14" height="48" rx="2" fill="#ff8a4c"/>
 <rect x="202" y="146" width="14" height="58" rx="2" fill="#ff8a4c"/>
 <path d="M256 140 L280 184 L232 184 Z" fill="#f15a22"/>
 <rect x="254" y="153" width="4" height="17" rx="2" fill="#fff"/><circle cx="256" cy="176" r="2.6" fill="#fff"/>
 <rect x="196" y="228" width="22" height="24" fill="#e6dcd6"/>
 <rect x="166" y="250" width="82" height="10" rx="5" fill="#ddd2cb"/>
 <g transform="translate(40 120)"><rect y="0" width="58" height="20" rx="5" fill="url(#trO)"/>
  <rect y="24" width="58" height="20" rx="5" fill="url(#trO)"/><rect y="48" width="58" height="20" rx="5"
  fill="url(#trO)"/><circle cx="48" cy="10" r="2.5" fill="#fff"/><circle cx="48" cy="34" r="2.5" fill="#fff"/>
  <circle cx="48" cy="58" r="2.5" fill="#fff"/></g>
 <g transform="translate(292 214)"><rect y="0" width="62" height="20" rx="5" fill="url(#trO)"/>
  <rect y="24" width="62" height="20" rx="5" fill="url(#trO)"/><rect y="48" width="62" height="20" rx="5"
  fill="url(#trO)"/><circle cx="52" cy="10" r="2.5" fill="#fff"/><circle cx="52" cy="34" r="2.5" fill="#fff"/>
  <circle cx="52" cy="58" r="2.5" fill="#fff"/></g>
 <path d="M98 150 L112 150 M302 260 L292 260" stroke="#f3c2ab" stroke-width="1.5" stroke-dasharray="3 3"/>
</svg>"""

_FEATURES = (("monitor_heart", "Monitor pipelines"), ("query_stats", "Analyze failures"),
             ("tips_and_updates", "Get fix plans"), ("verified_user", "Recover safely"))
_TRUST = ("Read-only investigation", "Human-approved actions", "Full audit trail")


def _login_hero() -> str:
    features = "".join(f'<div class="tr-feature"><span class="tr-feature-icon">{icon}</span>{html.escape(label)}'
                       '</div>' for icon, label in _FEATURES)
    trust = "".join(f"<span><i>check_circle</i>{html.escape(t)}</span>" for t in _TRUST)
    return (f'<div class="tr-hero">{_ILLUSTRATION}<div class="tr-hero-top">{_logo_html("tr-hero-logo")}'
            f'<span class="tr-hero-brand">Pipeline reliability</span></div><h1>{APP_TITLE}</h1>'
            '<p class="tr-hero-tag">Turn pipeline failures into evidence-backed diagnoses and human-approved '
            f'recoveries.</p><div class="tr-features">{features}</div><div class="tr-trust">{trust}</div></div>')


def _password_sign_in(username: str, password: str) -> None:
    if not username or not password:
        st.error("Enter your username and password.")
        return
    # SPEC Part M: forward the browser's address only from behind a listed proxy, read from the X-Forwarded-For that
    # proxy appended; Streamlit's own address field only decides the loopback case and is never forwarded.
    received = ",".join(st.context.headers.get_all("X-Forwarded-For"))
    forwarded = browser_address(st.context.ip_address, received, os.environ.get("TRUSTED_PROXIES", ""))
    warning = unlisted_forwarding_warning(os.environ.get("TRUSTED_PROXIES", ""),
                                          os.environ.get("TRUSTED_UI_SERVERS", ""), forwarded_present=bool(received))
    if warning:
        _ui_log.warning(warning)
    try:
        result = TriageApi(API_URL).login(username.strip(), password, forwarded_for=forwarded)
    except ApiError as exc:
        st.error({401: "Invalid username or password.",
                  429: "Too many failed sign-ins. Wait a few minutes and try again.",
                  404: "Password sign-in is not enabled on this server."}.get(exc.status, exc.detail))
        return
    except Exception as exc:
        st.error(unreachable_text(exc))
        return
    st.session_state.update(token=result["token"], me=result["principal"], session_expires_at=result["expires_at"],
                            must_change_password=bool(result.get("must_change_password")))
    st.rerun()


def _token_sign_in(token: str) -> None:
    try:
        me = TriageApi(API_URL, token=token.strip()).get("/me")
    except ApiError:
        st.error("That token was not accepted.")
        return
    except Exception as exc:
        st.error(unreachable_text(exc))
        return
    st.session_state.update(token=token.strip(), me=me)
    st.session_state.pop("session_expires_at", None)
    st.rerun()


def page_login(health: dict[str, Any]) -> None:
    """Shown instead of every page when the API uses token auth and nobody is signed in. The mode banners
    (spec Part P) appear as an 'Environment' row inside the card instead of the bottom ribbon."""
    st.markdown(_LOGIN_CSS, unsafe_allow_html=True)
    with st.container(key="login_shell"):
        hero, form = st.columns([1.12, 1], gap="small")
        hero.container(key="login_hero").markdown(_login_hero(), unsafe_allow_html=True)
        with form.container(key="login_card"):
            st.markdown('<p class="tr-eyebrow">Your team\'s workspace</p>', unsafe_allow_html=True)
            st.header("Sign in")
            st.markdown(f'<p class="tr-login-sub">Access your {APP_TITLE}</p>'
                        f'<div class="tr-env"><b>Environment</b>{chip_html(banner_chips(health))}</div>',
                        unsafe_allow_html=True)
            notice = st.session_state.pop("auth_notice", None)
            if notice:
                st.info(notice)
            with st.form("login", border=False):
                username = st.text_input("Username", placeholder="Enter your username", autocomplete="username",
                                         icon=":material/person:")
                password = st.text_input("Password", type="password", placeholder="Enter your password",
                                         autocomplete="current-password", icon=":material/lock:")
                submitted = st.form_submit_button("Sign in", type="primary", width="stretch")
            if st.button("Forgot password?", type="tertiary", key="forgot_password"):
                st.session_state["show_forgot"] = not st.session_state.get("show_forgot", False)
            if st.session_state.get("show_forgot"):
                st.info("Passwords are stored only as one-way hashes, so they cannot be recovered. Ask an "
                        "administrator to reset yours on the Users page: you get a one-time password, which you "
                        "change when you sign in.")
            if submitted:
                _password_sign_in(username, password)
            st.markdown('<div class="tr-or">Or</div>', unsafe_allow_html=True)
            if st.button("Sign in with an API token", icon=":material/key:", key="token_toggle", width="stretch"):
                st.session_state["show_token_login"] = not st.session_state.get("show_token_login", False)
            if st.session_state.get("show_token_login"):
                token = st.text_input("API token", type="password", key="api_token_input",
                                      help="For service accounts and automation. Tokens are created with "
                                           "`python -m api.cli create-principal`.")
                if st.button("Use token") and token:
                    _token_sign_in(token)
            st.markdown('<p class="tr-login-foot">New here? Contact your administrator.</p>', unsafe_allow_html=True)
    st.markdown(f'<p class="tr-page-foot">{brand.footer()}</p>', unsafe_allow_html=True)


# ----------------------------------------------------------------------------- pages


URGENT_HINTS = {"EXECUTION_UNCERTAIN": "Dispatch outcome unknown; being reconciled, never resent.",
                "RECONCILING": "Reading Airflow state to learn whether the clear was applied.",
                "ESCALATED": "The agent stopped; a human must decide.",
                "BLOCKED": "The plan was refused by policy or live re-validation."}


def next_step(api: TriageApi, key: str) -> None:
    """The way in, for an empty page: a new HUMAN ADMIN who is still alone adds the team first; then Connect a platform
    while nothing is connected, then Failed Runs (diagnose a failed run there). Navigation only."""
    if is_human_admin(api):
        try:
            alone = len(api.get("/principals").get("principals", [])) <= 1
        except Exception:  # noqa: BLE001 - e.g. demo auth: no user management
            alone = False
        if alone:
            st.button("Add your team", key=f"next-users-{key}", type="primary", icon=":material/group_add:",
                      on_click=go_to, args=("Users",), help="Create the people who will use the agent, with their "
                                                             "roles. Each gets a one-time password.")
    if not (call(api.get, "/airflow-connections") or []):
        st.button("Connect a platform", key=f"next-connect-{key}", type="primary", icon=":material/link:",
                  on_click=go_to, args=("Connect a platform",))
    else:
        st.button("Failed Runs", key=f"next-failed-{key}", type="primary", icon=":material/running_with_errors:",
                  on_click=go_to, args=("Failed Runs",))


def go_to(page: str, incident_id: str | None = None) -> None:
    """Button callback: switch page (and optionally the selected incident) before the next run."""
    st.session_state["nav"] = page
    if incident_id:
        st.session_state["incident_id"] = incident_id


def open_healing_settings(pipeline_id: str) -> None:
    """Button callback: open Register Pipeline with this pipeline selected. Navigation only: it sends nothing,
    changes no setting and fills in nothing; the form shows the saved registration, and only a HUMAN ADMIN saving
    it there can turn healing on."""
    st.session_state["register_start"] = pipeline_id
    go_to("Register Pipeline")


def is_human_admin(api: TriageApi) -> bool:
    """For showing admin-only shortcuts (GET /me). The UI decides nothing: the API enforces every role regardless."""
    me = call(api.get, "/me") or {}
    return me.get("principal_type") == "HUMAN" and "ADMIN" in (me.get("roles") or [])


def is_human_engineer(api: TriageApi) -> bool:
    """HUMAN with ENGINEER or ADMIN (GET /me), for showing the healing setup request. The API enforces it."""
    me = call(api.get, "/me") or {}
    return me.get("principal_type") == "HUMAN" and bool({"ENGINEER", "ADMIN"} & set(me.get("roles") or []))


def healing_setup_request_form(api: TriageApi, pipeline_id: str, key: str) -> None:
    """SPEC Part Q: ask the admins, through the configured channel, to set up healing for this pipeline. The server
    works out what is missing; the note is optional and sent as plain text. Nothing is changed by asking."""
    with st.form(f"setup-request-{key}", border=False, clear_on_submit=True):
        note = st.text_input("Note for the admins (optional)", max_chars=500,
                             placeholder="e.g. this load fails on network blips most nights")
        if st.form_submit_button("Ask an admin to set up healing", icon=":material/notifications:"):
            result = call(api.post, f"/pipelines/{pipeline_id}/healing-setup-request", {"note": note or None})
            if result:
                missing = result.get("missing") or []
                st.success("Sent to the admins. Nothing was changed. "
                           + ("Still missing: " + "; ".join(missing) + "." if missing
                              else "Nothing is missing on the server's side."))


def _server_now() -> datetime:
    """The API's clock (the DEMO CLOCK in demo mode), so countdowns match what the server enforces."""
    raw = st.session_state.get("health", {}).get("server_time")
    try:
        return datetime.fromisoformat(raw) if raw else datetime.now(timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc)


def _expires_in(expires_at: str | None) -> str:
    if not expires_at:
        return "-"
    try:
        left = datetime.fromisoformat(expires_at) - _server_now()
    except ValueError:
        return expires_at
    if left.total_seconds() <= 0:
        return "expired"
    minutes = int(left.total_seconds() // 60)
    return f"{minutes // 60} h {minutes % 60} min" if minutes >= 60 else f"{minutes} min"


def _healing_label(b: dict[str, Any]) -> str:
    return "HALTED" if b.get("halted") else ("enabled" if b.get("healing_enabled") else "disabled")


def _incident_rows(incidents: list[dict[str, Any]], reports: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    rows = []
    for incident in incidents:
        r = reports.get(incident["incident_id"], {})
        rows.append({"incident": incident["incident_id"], "pipeline": incident["pipeline_id"],
                     "task": incident["task_id"], "execution": incident["execution_id"],
                     "category": incident.get("category") or r.get("failure_category"),
                     "remediation class": r.get("remediation_class"),
                     "root-cause conf.": ui.dot(r.get("confidence")),
                     "remediation conf.": ui.dot(r.get("remediation_confidence")),
                     "rerun safety": ui.dot(r.get("rerun_safety")),
                     "state": ui.state_dot(incident["state"], incident.get("dry_run_complete")),
                     "verification": r.get("verification_status"), "created": ui.short_time(r.get("created_at"))})
    rows.sort(key=lambda row: row["created"], reverse=True)
    return rows


TREND_DAYS = 14
TREND_CLASSES = ("AUTOMATABLE", "MANUAL_FIX_REQUIRED", "NO_ACTION_REQUIRED", "BLOCKED")
TREND_COLORS = {"AUTOMATABLE": "#F15A22", "MANUAL_FIX_REQUIRED": "#D97706", "NO_ACTION_REQUIRED": "#16A34A",
                "BLOCKED": "#DC2626"}


def _daily_trend(reports: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One row per day for the TREND_DAYS days ending at the latest report, with a count per remediation class."""
    counts: dict[str, dict[str, int]] = {}
    for r in reports:
        day = (r.get("created_at") or "")[:10]
        if day and r.get("remediation_class") in TREND_CLASSES:
            counts.setdefault(day, dict.fromkeys(TREND_CLASSES, 0))[r["remediation_class"]] += 1
    if not counts:
        return []
    last = date.fromisoformat(max(counts))
    window = [(last - timedelta(days=offset)).isoformat() for offset in range(TREND_DAYS - 1, -1, -1)]
    return [{"day": d[5:], **counts.get(d, dict.fromkeys(TREND_CLASSES, 0))} for d in window]


def monitoring_line(data: dict[str, Any]) -> str:
    """SPEC Z11.2: one plain line about the read-only poller and automatic registration."""
    poller, auto = data.get("poller") or {}, data.get("auto_register") or {}
    if poller.get("running"):
        parts = [f"Watching for failures every {poller.get('interval_seconds')} s (read-only)"]
        sweeps = poller.get("connections") or {}
        last = max((s.get("at") or "" for s in sweeps.values()), default="")
        errors = sorted({s["error"] for s in sweeps.values() if s.get("error")})
        if last:
            parts.append(f"last check {last[:19].replace('T', ' ')} UTC")
        if errors:
            parts.append("problem: " + "; ".join(errors))
    else:
        parts = ["Not watching for failures: the poller is off (POLLER_ENABLED)" if not poller.get("enabled")
                 else "The poller is not running in this process"]
    parts.append("new DAGs are registered automatically, healing off" if auto.get("running")
                 else "new DAGs are registered only by import")
    return " · ".join(parts) + "."


def page_overview(api: TriageApi) -> None:
    ui.page_header("Overview", "Live status of pipeline incidents, approvals and healing.", "space_dashboard")
    b = st.session_state.get("health", {}).get("banners", {})
    status = st.columns(4)
    status[0].metric("Execution mode", b.get("execution_mode", "?"),
                     help="DRY_RUN records what would be cleared; LIVE really clears approved task instances.")
    status[1].metric("Healing", _healing_label(b), help="The global HEALING_ENABLED switch (and the admin halt).")
    status[2].metric("Auth provider", b.get("auth_provider", "?"))
    status[3].metric("LLM", b.get("llm_mode", "?"), help="MOCK = scripted output, not a real model.")
    watch = call(api.get, "/monitoring")
    if watch:
        st.caption(monitoring_line(watch))

    incidents = call(api.get, "/incidents") or []
    reports = {r["incident_id"]: r for r in (call(api.get, "/reports") or [])}
    pending = call(api.get, "/approvals/pending") or []
    urgent, dry_runs = split_attention(incidents)
    ui.kpis([
        ("Incidents", len(incidents), "inventory_2", "blue", "all time"),
        ("Awaiting approval", len(pending), "pending_actions", "orange", "plans waiting for a human"),
        ("Needs a human", len(urgent), "warning", "red" if urgent else "green", "escalated, blocked or uncertain"),
        ("Dry runs", len(dry_runs), "science", "blue", "finished; nothing sent to Airflow"),
        ("Resolved", resolved_count(incidents), "task_alt", "green", "not counting closed dry runs"),
    ])

    left, right = st.columns([2, 1], gap="medium")
    with left, ui.card("attention"):
        ui.section("Needs attention", "notification_important", f"{len(pending) + len(urgent)} item(s)")
        if not pending and not urgent:
            ui.empty("All clear", "No plans awaiting approval, nothing escalated, blocked or uncertain.",
                     "verified")
        for view in pending:
            plan = view["plan"]
            target = plan.get("target") or {}
            tasks = ", ".join(t["task_id"] for t in plan["task_instances_to_clear"])
            row, action = st.columns([5, 1], vertical_alignment="center")
            with row:
                ui.attention_row(
                    "pending_actions", "orange", f"Awaiting approval · {target.get('dag_id')}",
                    ui.badge("AWAITING_APPROVAL", label="Awaiting approval") + ui.badge(plan["risk_level"], risk=True,
                                                                                         label=f"{plan['risk_level']} risk")
                    + f"{html.escape(plan['action_type'])} on {html.escape(tasks)} · run "
                      f"{html.escape(target.get('dag_run_id') or '')} · {view['valid_approvals']}/"
                      f"{view['approvals_required']} approvals · expires in {_expires_in(plan.get('expires_at'))} · "
                      f"{'you may approve' if view['caller_may_approve'] else 'you cannot approve'} · "
                      f"<code>{html.escape(plan['incident_id'])}</code>")
            action.button("Review", key=f"ov-review-{plan['remediation_id']}", on_click=go_to,
                          args=("Incident Details", plan["incident_id"]), type="primary")
        for incident in urgent:
            row, action = st.columns([5, 1], vertical_alignment="center")
            with row:
                ui.attention_row("error", "red", f"{incident['pipeline_id']} · {incident['task_id']}",
                                 ui.badge(incident["state"]) + html.escape(URGENT_HINTS[incident["state"]])
                                 + f" · <code>{html.escape(incident['incident_id'])}</code>")
            action.button("Open", key=f"ov-open-{incident['incident_id']}", on_click=go_to,
                          args=("Incident Details", incident["incident_id"]))
        if dry_runs:
            ui.section("Finished dry runs", "science", f"{len(dry_runs)} item(s) · nothing failed")
        for incident in dry_runs:
            row, action = st.columns([5, 1], vertical_alignment="center")
            with row:
                ui.attention_row("science", "blue", f"{incident['pipeline_id']} · {incident['task_id']}",
                                 ui.state_badge(incident["state"], True) + html.escape(DRY_RUN_HINT)
                                 + f" · <code>{html.escape(incident['incident_id'])}</code>")
            action.button("Open", key=f"ov-dry-{incident['incident_id']}", on_click=go_to,
                          args=("Incident Details", incident["incident_id"]))
    with right, ui.card("breakdown"):
        ui.section("Remediation classes", "donut_large")
        classes: dict[str, int] = {}
        for r in reports.values():
            classes[r["remediation_class"]] = classes.get(r["remediation_class"], 0) + 1
        if not classes:
            st.caption("No reports yet.")
        for name in ("AUTOMATABLE", "MANUAL_FIX_REQUIRED", "NO_ACTION_REQUIRED", "BLOCKED"):
            count = classes.get(name, 0)
            st.progress(count / max(len(reports), 1), text=f"{name.replace('_', ' ').title()} · {count}")

    with ui.card("trend"):
        ui.section("Incidents per day", "bar_chart", "by remediation class")
        trend = _daily_trend(list(reports.values()))
        if trend:
            shown = [c for c in TREND_CLASSES if any(row[c] for row in trend)]
            st.bar_chart(trend, x="day", y=shown, color=[TREND_COLORS[c] for c in shown], height=220,
                         x_label="", y_label="incidents")
        else:
            st.caption("No reports yet.")

    with ui.card("recent"):
        ui.section("Recent incidents", "history")
        if not incidents:
            ui.empty("No incidents yet", "Connect your Airflow, then diagnose a failed run from Failed Runs.", "inbox")
            next_step(api, "overview")
            return
        st.dataframe(_incident_rows(incidents, reports), width="stretch", hide_index=True)


def effective_healing(pipeline: dict[str, Any], b: dict[str, Any], caps: dict[str, Any] | None) -> tuple[str, str]:
    """What healing will actually do for this pipeline right now (display only; the API enforces it)."""
    if caps and caps.get("healing") == "NOT_APPLICABLE":
        if pipeline.get("connection_id"):
            return "not set up", ("No write access is saved for its Airflow connection (HUMAN ADMIN: Connect "
                                  "Airflow, Write access for healing); until then the agent diagnoses and guides only.")
        return "not applicable", "This platform has no remediation executor (investigation only)."
    if not pipeline.get("healing_enabled"):
        return "disabled", "The pipeline's healing_enabled flag is off; plans are never executed."
    if not b.get("healing_enabled"):
        return "disabled globally", "Global HEALING_ENABLED is false; every plan is blocked."
    if b.get("halted"):
        return "halted", "An administrator halted healing; every pending plan is blocked."
    if b.get("execution_mode") != "LIVE":
        return "allowed, dry-run only", ("If a future failure gets an approved plan, it is recorded as 'would have "
                                         "cleared'; nothing is dispatched.")
    return "allowed (LIVE)", ("If a future failure gets a plan and a human approves it, the approved task instances "
                              "are really cleared in Airflow. Nothing runs without that approval.")


HEALING_TONES = {"allowed (LIVE)": "red", "allowed, dry-run only": "blue", "disabled": "gray",
                 "disabled globally": "gray", "halted": "amber", "not applicable": "gray", "not set up": "amber"}


def page_pipelines(api: TriageApi) -> None:
    head, action = st.columns([4, 1], vertical_alignment="center")
    with head:
        ui.page_header("Pipelines", "Registered pipelines, their healing setting and what the agent can read.",
                       "account_tree")
    action.button("Register pipeline", icon=":material/add:", type="primary", width="stretch",
                  on_click=go_to, args=("Register Pipeline",))
    st.caption("Healing runs only when the global HEALING_ENABLED, the pipeline's own healing switch and "
               "HEALING_EXECUTION_MODE=LIVE are all on and, in LIVE, the pipeline's Airflow connection has verified "
               "write access. Every action still needs approval from a listed approver.")
    pipelines = call(api.get, "/pipelines") or []
    if not pipelines:
        with ui.card("no-pipelines"):
            ui.empty("No pipelines registered yet", "Import your pipelines on Connect a platform; their failures then "
                     "show on Failed Runs.", "account_tree")
            next_step(api, "pipelines")
        return
    banner_state = st.session_state.get("health", {}).get("banners", {})
    admin = is_human_admin(api)
    for p in pipelines:
        caps = call(api.get, f"/capabilities/{p['pipeline_id']}")
        status, detail = effective_healing(p, banner_state, caps)
        with ui.card(f"pipe-{p['pipeline_id']}"):
            title, act = st.columns([3, 1], vertical_alignment="center")
            title.markdown(
                f"<div class='tr-row-title' style='font-size:17px'>{html.escape(p.get('pipeline_name') or p['pipeline_id'])}"
                f" <span style='color:#8a8fa0;font-weight:500;font-size:13px'>{html.escape(p['pipeline_id'])}</span></div>"
                + ui.badge(p["platform"], tone_name="blue") + ui.badge(p.get("environment") or "-", tone_name="gray")
                + ui.badge(status, label=f"healing: {status}", tone_name=HEALING_TONES.get(status, "gray")),
                unsafe_allow_html=True)
            if p["healing_enabled"] and act.button("Turn healing off", key=f"heal-off-{p['pipeline_id']}",
                                                   icon=":material/power_settings_new:", width="stretch",
                                                   help="Any engineer can turn healing off; turning it back on requires a HUMAN ADMIN."):
                if call(api.post, "/pipelines/register", {**p, "healing_enabled": False}):
                    st.success("Healing turned off for this pipeline (turning it back on requires a HUMAN ADMIN).")
                    st.rerun()
            if not p["healing_enabled"] and admin:
                act.button("Open healing settings", key=f"heal-settings-{p['pipeline_id']}",
                           icon=":material/settings:", width="stretch", on_click=open_healing_settings,
                           args=(p["pipeline_id"],),
                           help="Turning healing on requires a HUMAN ADMIN; nothing changes until you save there.")
            ui.kv([("Allowed actions", ", ".join(p.get("allowed_actions") or []) or "none"),
                   ("Approvers", approval_view.approvers_line(p.get("approver_ids"))),
                   ("Task policies", f"{len(p.get('task_policies') or {})} task(s)"),
                   ("Healing setting", f"{status}: {detail}")])
            declarations_summary(p)
            check_declarations_summary(p)
            healing_checklist_panel(api, p["pipeline_id"])
            if status in ("not set up", "disabled") and not admin and is_human_engineer(api):
                healing_setup_request_form(api, p["pipeline_id"], f"pipelines-{p['pipeline_id']}")
            with st.expander(f"Details · healing setting: {status}"):
                policies, capabilities, raw = st.tabs(["Task policies", "Capabilities", "Raw registration"])
                with policies:
                    rows = [{"task": t, **pol} for t, pol in (p.get("task_policies") or {}).items()]
                    if rows:
                        st.dataframe(rows, width="stretch", hide_index=True)
                    else:
                        st.caption("No task policies.")
                with capabilities:
                    if caps:
                        st.markdown(ui.badge(caps["healing"], label=f"platform healing: {caps['healing']}",
                                             tone_name="green" if caps["healing"] == "AVAILABLE" else "gray")
                                    + "".join(ui.badge(a, tone_name="orange") for a in caps["action_capabilities"]),
                                    unsafe_allow_html=True)
                        st.dataframe([{"tool": k, "status": ui.dot(v)} for k, v in caps["tools"].items()],
                                     width="stretch", hide_index=True)
                with raw:
                    st.json(p)


CHECK_ICONS = {"done": ":material/check_circle:", "missing": ":material/radio_button_unchecked:",
               "waiting": ":material/hourglass_empty:", "declared": ":material/verified:",
               "at_diagnosis": ":material/search:"}


def healing_checklist_panel(api: TriageApi, pipeline_id: str) -> None:
    """SPEC Part P: what healing needs, each item done or missing with who does it. It only shows; nothing here
    changes a setting, and a complete checklist never makes a plan executable."""
    view = call(api.get, f"/pipelines/{pipeline_id}/healing-checklist")
    if not view:
        return
    done = sum(item["state"] == "done" for item in view["items"])
    with st.expander(f"Healing checklist · {done} of {len(view['items'])} done", icon=":material/checklist:"):
        for item in view["items"]:
            st.markdown(f"{CHECK_ICONS[item['state']]} **{item['label']}** · {item['state']} · who: {item['who']}")
            if item["state"] != "done":
                st.caption(item["missing"] or item["detail"])
        if view["tasks"]:
            st.markdown("**Rerun safety, per task** (who: ENGINEER)")
            for task in view["tasks"]:
                st.markdown(f"{CHECK_ICONS[task['state']]} `{task['task_id']}`: {task['detail']}")
        st.caption(view["note"])


def _day(value: str | None) -> str:
    return (value or "")[:10] or "-"


def declarations_summary(p: dict[str, Any]) -> None:
    """SPEC F1 on the Pipelines page: declarer, dates and expiry, with a warning before it expires."""
    declarations = p.get("idempotency_declarations") or {}
    for task, d in sorted(declarations.items()):
        who = d.get("reconfirmed_by") or d["declared_by"]
        when = _day(d.get("reconfirmed_at") or d["declared_at"])
        line = (f"**{task}**: owner idempotency declaration by {who} on {when}, valid until {_day(d['expires_at'])}. "
                "An unknown write state of this task counts as safe with conditions (never safe).")
        if not d["valid"]:
            st.caption(f":material/block: {line} **No longer counts:** {d['reason']}.")
        elif d.get("expires_soon"):
            st.warning(f"{line} It expires within 14 days; re-confirm it on Register Pipeline if it still holds.",
                       icon=":material/schedule:")
        else:
            st.caption(f":material/verified: {line}")


def check_declarations_summary(p: dict[str, Any]) -> None:
    """SPEC L9a on the Pipelines page: each declared check task, what it covers, who declared it and until when."""
    for d in p.get("check_declarations") or []:
        who = d.get("reconfirmed_by") or d["declared_by"]
        when = _day(d.get("reconfirmed_at") or d["declared_at"])
        line = (f"**{d['task_id']}**: declared check task covering {', '.join(d['covered_task_ids'])}, by {who} on "
                f"{when}, valid until {_day(d['expires_at'])}. {CHECK_CAVEAT_TEXT}.")
        if d["valid"]:
            st.caption(f":material/rule: {line}")
        else:
            st.caption(f":material/block: {line} **No longer counts:** {d['reason']}.")


def declared_checks_panel(result: dict[str, Any]) -> None:
    rows = declared_check_rows(result)
    if not rows:
        return
    ui.section("Declared check tasks", "rule", "owner-declared checks of the data the fix re-ran")
    st.dataframe(rows, width="stretch", hide_index=True)
    st.caption(check_caveat_line())


CHECK_DECLARATION_HELP = (
    "Declare a **check task** only if all three are true: it **checks the data written by the tasks it covers**, "
    "it **writes nothing** to any target, and it **fails when the check fails**. The covered tasks must be upstream "
    "of it in the DAG. After a fix re-runs a covered task, the agent then counts the fix as verified only if this "
    "check ran again and passed; if it fails, the fix did not work. A passing check does not prove the data is "
    "correct. A declaration never makes anything run and never changes a plan.")


def check_declarations_card(api: TriageApi, current: dict[str, Any]) -> None:
    """SPEC L9a: declare, re-confirm or revoke a check task (HUMAN ENGINEER or ADMIN; the server records who and
    when)."""
    pipeline_id = current["pipeline_id"]
    with ui.card("check-declarations"):
        ui.section("Declared check tasks", "rule", "only tasks whose policy says they write nothing")
        st.markdown(CHECK_DECLARATION_HELP)
        policies = current.get("task_policies") or {}
        candidates = sorted(t for t, p in policies.items() if p.get("write_mode") == "none")
        if not candidates:
            st.caption("No task's policy says it writes nothing (write mode none), so none can be a check task.")
            return
        existing = {d["task_id"]: d for d in current.get("check_declarations") or []}
        task = st.selectbox("Check task", candidates, key=f"check-task-{pipeline_id}")
        base = f"/pipelines/{pipeline_id}/tasks/{task}/check-declaration"
        if task in existing:
            check_declarations_summary({"check_declarations": [existing[task]]})
        with st.form(f"check-declare-{pipeline_id}-{task}", border=False):
            covered = st.multiselect("Tasks it checks (must be upstream of it)",
                                     sorted(t for t in policies if t != task))
            checks = st.checkbox("It checks the data these tasks write")
            nothing = st.checkbox("It writes nothing to any target")
            fails = st.checkbox("It fails when the check fails")
            if st.form_submit_button("Declare" if task not in existing else "Declare again", type="primary"):
                if not covered:
                    st.error("Choose at least one task it checks.")
                elif not (checks and nothing and fails):
                    st.error("All three statements must be true. If you don't know, don't declare.")
                elif call(api.post, base, {"covered_task_ids": covered, "checks_covered_data": True,
                                            "writes_nothing": True, "fails_when_check_fails": True}):
                    st.success(f"Declared {task} as a check task. No plan was changed.")
        if task in existing and existing[task].get("revoked_at") is None:
            a, b = st.columns(2)
            if a.button("Re-confirm", key=f"check-reconfirm-{pipeline_id}-{task}", icon=":material/autorenew:"):
                if call(api.post, base + "/reconfirm", {}):
                    st.success("Re-confirmed.")
            reason = b.text_input("Reason to revoke", key=f"check-revoke-reason-{pipeline_id}-{task}")
            if b.button("Revoke", key=f"check-revoke-{pipeline_id}-{task}", icon=":material/cancel:"):
                if not reason.strip():
                    st.error("Give a reason.")
                elif call(api.post, base + "/revoke", {"reason": reason}):
                    st.success("Revoked. Verification no longer uses it.")


DECLARATION_HELP = (
    "Declare only if both are true. **Same final state:** running the task again leaves the target exactly as one "
    "clean run would, whether the failed attempt wrote fully, partly or not at all (e.g. INSERT OVERWRITE of the "
    "run's partition, a MERGE or upsert by a stable business key, a full refresh of the whole table, a snapshot "
    "named by the run's date; not appending rows, inserting with generated keys, writing files with random or "
    "time-stamped names, or incrementing counters). **No external side effects that must not repeat:** no email or "
    "alert, no payment or other non-idempotent API call, nothing published to a queue or topic, no other system "
    "triggered, no audit or ledger rows a repeat would duplicate. \"Don't know\" is not a declaration: leave it "
    "undeclared and the agent keeps refusing to re-run a task whose write state it cannot see.")


def declarations_card(api: TriageApi, current: dict[str, Any]) -> None:
    """SPEC F1: declare, re-confirm or revoke (HUMAN ENGINEER or ADMIN; the server records who and when)."""
    pipeline_id = current["pipeline_id"]
    with ui.card("declarations"):
        ui.section("Owner idempotency declarations", "fact_check",
                   "only for overwrite, upsert, full_refresh or snapshot tasks with no state mechanism")
        st.markdown(DECLARATION_HELP)
        declarations = current.get("idempotency_declarations") or {}
        tasks = sorted((current.get("task_policies") or {}).keys())
        if not tasks:
            st.caption("Register task policies first.")
            return
        task = st.selectbox("Task", tasks, key=f"decl-task-{pipeline_id}")
        base = f"/pipelines/{pipeline_id}/tasks/{task}/idempotency-declaration"
        existing = declarations.get(task)
        if existing:
            declarations_summary({"idempotency_declarations": {task: existing}})
        with st.form(f"declare-{pipeline_id}-{task}", border=False):
            same = st.checkbox("Same final state after a full, partial or no write")
            no_side = st.checkbox("No external side effects that must not repeat")
            if st.form_submit_button("Declare" if not existing else "Declare again", type="primary"):
                if not (same and no_side):
                    st.error("Both statements must be true. If you don't know, don't declare.")
                elif call(api.post, base, {"same_final_state": True, "no_external_side_effects": True}):
                    st.success(f"Declared for {task}. Plans that rested on an earlier declaration were voided.")
        if existing and existing.get("revoked_at") is None:
            a, b = st.columns(2)
            if a.button("Re-confirm", key=f"reconfirm-{pipeline_id}-{task}", icon=":material/autorenew:"):
                if call(api.post, base + "/reconfirm", {}):
                    st.success("Re-confirmed. Plans that rested on the old dates were voided; triage again.")
            reason = b.text_input("Reason to revoke", key=f"revoke-reason-{pipeline_id}-{task}")
            if b.button("Revoke", key=f"revoke-{pipeline_id}-{task}", icon=":material/cancel:"):
                if not reason.strip():
                    st.error("Give a reason.")
                elif call(api.post, base + "/revoke", {"reason": reason}):
                    st.success("Revoked. Plans that rested on it were voided.")


def page_register(api: TriageApi) -> None:
    ui.page_header("Register Pipeline", "Describe a pipeline so the agent can triage it, and decide whether it may "
                   "ever heal.", "add_circle")
    form_col, help_col = st.columns([2, 1], gap="medium")
    with help_col, ui.card("register-help"):
        ui.section("How healing is gated", "shield")
        st.markdown("- **Off by default.** Turning healing on needs a HUMAN ADMIN.\n"
                    "- **Three switches:** global `HEALING_ENABLED`, this pipeline's flag, and LIVE mode.\n"
                    "- **Every plan needs approval** from a listed approver, for the exact plan. The ADMIN role "
                    "alone never approves.\n"
                    "- **The four answers drive rerun safety.** 'Don't know' means UNKNOWN safety, which blocks.")
    existing = {p["pipeline_id"]: p for p in (call(api.get, "/pipelines") or [])}
    if st.session_state.get("register_start") not in ("New pipeline", *existing):
        st.session_state.pop("register_start", None)  # opened for a pipeline that is no longer registered
    with form_col:
        start = st.selectbox("Start from", ["New pipeline", *sorted(existing)], key="register_start",
                             help="Pick a registered pipeline to edit its current settings instead of replacing them.")
    current = existing.get(start, {})
    if current.get("connection_id"):
        form_col.caption(f":material/link: Imported from Airflow connection {current['connection_id']}; saving keeps "
                         "that link.")
    suffix = start  # new widget keys per choice, so the defaults below are applied
    try:  # the picker's choices; the server checks every listed id again when saving and when approving
        candidates = api.get("/approver-candidates").get("approver_ids", [])
    except Exception:  # noqa: BLE001 - e.g. a VIEWER: the list stays empty and saving is refused anyway
        candidates = []
    if current:
        tasks = sorted((current.get("task_policies") or {}).keys())
    else:  # outside the form, so the questions below follow it at once
        typed = form_col.text_input("Task ids (comma-separated)", "load", key=f"register-tasks-{suffix}",
                                    help="For Airflow, the DAG's task ids. Importing on Connect a platform reads them "
                                         "for you.")
        tasks = list(dict.fromkeys(t.strip() for t in typed.split(",") if t.strip()))
    with form_col, ui.card("register-form"), st.form(f"register-{suffix}", border=False):
        ui.section("Identity", "badge")
        a, b = st.columns(2)
        pipeline_id = a.text_input("Pipeline id", current.get("pipeline_id", "sales_etl"), help="For Airflow, the dag_id.",
                                   disabled=bool(current))
        name = b.text_input("Name", current.get("pipeline_name") or "Sales ETL")
        a, b = st.columns(2)
        platforms = ["airflow", "generic"]
        platform = a.selectbox("Platform", platforms, index=platforms.index(current.get("platform", "airflow")),
                               disabled=bool(current))
        environment = b.text_input("Environment", current.get("environment") or "production",
                                   help="'production' raises plan risk; non-production FAILED_TASK plans are LOW risk.")
        ui.section("Healing and approvals", "verified_user")
        healing = st.toggle("Healing on for this pipeline (HUMAN ADMIN)", value=bool(current.get("healing_enabled")))
        a, b = st.columns(2)
        actions = a.multiselect("Allowed actions", ["RETRY_FAILED_TASK", "RETRY_FAILED_DAG_RUN"],
                                default=current.get("allowed_actions", ["RETRY_FAILED_TASK"]))
        listed = list(current.get("approver_ids") or [])
        approvers = b.multiselect(
            "Approvers", sorted(set(candidates) | set(listed)), default=listed,
            format_func=lambda p: p if p in candidates else f"{p} (cannot approve now)",
            help="Enabled people who hold APPROVER. Changing this list needs a HUMAN ADMIN; an ADMIN can list "
                 "themselves only if they also hold APPROVER.")
        ui.section("Tasks", "tune", "the same four questions as on import")
        st.caption("Answer per task. 'Don't know' is always fine: the agent then refuses to re-run that task "
                   "automatically.")
        task_answers: dict[str, dict[str, str]] = {}
        for task in tasks:
            known = (current.get("policy_answers") or {}).get(task, {} if not current else None)
            if known is None and task in (current.get("task_policies") or {}):
                kind = current["task_policies"][task].get("task_type", "custom")
                st.caption(f"**{task}**: a {kind} policy these questions cannot express; it is kept as it is "
                           "(edit it under Advanced).")
                continue
            st.markdown(f"**{task}**")
            cols = st.columns(4)
            task_answers[task] = {
                q: cols[i].selectbox(label, list(ANSWER_LABELS[q]), format_func=ANSWER_LABELS[q].get,
                                     index=list(ANSWER_LABELS[q]).index((known or {}).get(q, "dont_know")),
                                     key=f"reg-{suffix}-{task}-{q}")
                for i, (q, label) in enumerate(QUESTIONS.items())}
        with st.expander("Advanced: task policies as JSON", icon=":material/data_object:"):
            st.caption("Only for policies the four questions cannot express (e.g. full_refresh or snapshot). A task "
                       "answered above takes its answers instead.")
            custom = {t: p for t, p in (current.get("task_policies") or {}).items()
                      if (current.get("policy_answers") or {}).get(t) is None}
            policies = st.text_area("Task policies as JSON (advanced)", json.dumps(custom, indent=2), height=140)
        ui.section("Declared upstream dependencies", "account_tree",
                   "JSON: task_id -> other DAGs (or tasks) it waits for")
        upstream = st.text_area(
            "Declared upstream dependencies", json.dumps(current.get("upstream_dependencies") or {}, indent=2),
            height=110, label_visibility="collapsed",
            help='e.g. {"wait_for_orders": [{"dag_id": "orders_etl"}]} or [{"dag_id": "orders_etl", "task_id": '
                 '"export"}]. When that DAG (or task) has since succeeded for the same date as a failed run, the agent '
                 "counts it as direct evidence the upstream cause cleared. Only declared DAGs are ever read; tasks in "
                 "this DAG's own graph need no declaration.")
        if st.form_submit_button("Register pipeline", type="primary", icon=":material/check:"):
            try:
                body = {"pipeline_id": pipeline_id, "pipeline_name": name, "platform": platform,
                        "environment": environment, "healing_enabled": healing, "allowed_actions": actions,
                        "approver_ids": list(approvers),
                        "task_policies": json.loads(policies or "{}"), "task_answers": task_answers,
                        "upstream_dependencies": json.loads(upstream or "{}")}
            except ValueError:
                st.error("The advanced task policies and the declared upstream dependencies must be valid JSON.")
                return
            if healing and not actions:
                st.error("Turning healing on needs at least one allowed action (e.g. RETRY_FAILED_TASK); with none, "
                         "every plan would be blocked.")
                return
            if healing and not body["approver_ids"]:
                st.error("Turning healing on needs at least one approver; with none, no plan could be approved.")
                return
            if current:  # keep what this form does not show
                body = {**current, **body}
            if call(api.post, "/pipelines/register", body):
                st.success(f"{'Updated' if current else 'Registered'} {pipeline_id}.")
    if current:
        with form_col:
            declarations_card(api, current)
            check_declarations_card(api, current)


def _failure_template(pipeline_id: str) -> str:
    if pipeline_id == HERO_FAILURE["dag_id"]:
        return json.dumps(HERO_FAILURE, indent=2)
    return json.dumps({"dag_id": pipeline_id, "dag_run_id": "<dag_run_id>", "task_id": "<failed task_id>",
                       "try_number": 1, "state": "failed", "end_date": datetime.now(timezone.utc).isoformat(
                           timespec="seconds"), "exception": "see task log"}, indent=2)


def _load_template() -> None:
    st.session_state["failure_payload"] = _failure_template(st.session_state.get("triage_pipeline", ""))


def page_run_triage(api: TriageApi) -> None:
    ui.page_header("Advanced: paste a failure", "Investigate a failure from a raw payload, e.g. from a platform "
                   "without a connection or for testing. For Airflow, use Connect a platform, then Failed Runs. "
                   "Investigation is read-only; nothing is changed.", "play_circle")
    pipelines = [p["pipeline_id"] for p in (call(api.get, "/pipelines") or [])]
    if not pipelines:
        with ui.card("no-pipelines"):
            ui.empty("No pipelines yet", "For Airflow, import pipelines on Connect a platform and diagnose from Failed "
                     "Runs. A pipeline of another platform must be registered first.", "account_tree")
            next_step(api, "triage")
            st.button("Register pipeline", on_click=go_to, args=("Register Pipeline",))
        return
    form_col, help_col = st.columns([2, 1], gap="medium")
    with form_col, ui.card("triage-form"):
        ui.section("Failure", "bug_report")
        pipeline_id = st.selectbox("Pipeline", pipelines, key="triage_pipeline", on_change=_load_template)
        if "failure_payload" not in st.session_state:
            st.session_state["failure_payload"] = _failure_template(pipeline_id)
        payload_label, template = st.columns([3, 1], vertical_alignment="bottom")
        payload_label.caption("Failure payload (JSON): the platform's failure context, e.g. an Airflow callback.")
        template.button("Load template", on_click=_load_template, icon=":material/restart_alt:", width="stretch")
        failure = st.text_area("Failure payload (JSON)", key="failure_payload", height=230,
                               label_visibility="collapsed")
        with st.expander("Manual evidence (generic platform only)"):
            manual = st.text_area("Manual evidence (generic platform, JSON list)", "[]", height=100)
        run = st.button("Run triage", type="primary", icon=":material/play_arrow:")
    with help_col, ui.card("triage-help"):
        ui.section("What happens next", "route")
        ui.timeline([("Evidence collected (read-only)", "logs, history, state", "secrets and PII masked"),
                     ("Investigation", "≤ 5 tool calls per cycle", "LLM-assisted, evidence-grounded"),
                     ("Deterministic verdicts", "rerun safety, confidence, class", "the LLM cannot override"),
                     ("Plan proposed", "only if AUTOMATABLE", "exact task list chosen by code"),
                     ("Your approval", "authenticated human", "nothing runs before this")])
    if run:
        try:
            body = {"pipeline_id": pipeline_id, "failure": json.loads(failure), "manual_evidence": json.loads(manual)}
        except ValueError:
            st.error("Payloads must be valid JSON.")
            return
        with st.spinner("Investigating…"):
            result = call(api.post, "/triage", body)
        if result:
            incident_id = result.get("incident_id")
            st.session_state["incident_id"] = incident_id
            report = result.get("report") or {}
            # A deduplicated request can return an incident whose dry run already finished: same label as elsewhere.
            dry_run_complete = (call(api.get, f"/incidents/{incident_id}/progress") or {}).get("dry_run", False)
            with ui.card("triage-result"):
                ui.section("Triage complete", "task_alt")
                st.markdown(ui.badge(report.get("remediation_class", "?"))
                            + ui.state_badge(report.get("incident_state", "?"), dry_run_complete)
                            + ui.badge(report.get("failure_category", "?"), tone_name="blue")
                            + (ui.badge("deduplicated", tone_name="gray") if result.get("deduplicated") else ""),
                            unsafe_allow_html=True)
                st.success(f"Incident {incident_id} "
                           + (f"(deduplicated: {result['deduplicated']})" if result.get("deduplicated") else ""))
                st.button("Open incident", type="primary", on_click=go_to, args=("Incident Details", incident_id),
                          icon=":material/open_in_new:")


def _incident_picker(api: TriageApi) -> str | None:
    incidents = call(api.get, "/incidents") or []
    ids = [i["incident_id"] for i in incidents]
    if not ids:
        with ui.card("no-incidents"):
            ui.empty("No incidents yet", "Connect your Airflow, then diagnose a failed run from Failed Runs.", "inbox")
            next_step(api, "incidents")
        return None
    labels = {i["incident_id"]: f"{i['incident_id']} · {i['pipeline_id']}/{i['task_id']} · {i['state']}"
              for i in incidents}
    current = st.session_state.get("incident_id")
    choice = st.selectbox("Incident", ids, index=ids.index(current) if current in ids else 0,
                          format_func=lambda i: labels[i])
    st.session_state["incident_id"] = choice
    return choice


def remediation_panel(api: TriageApi, view: dict[str, Any], may_approve: bool, audit: list[dict[str, Any]],
                      may_reject: bool = False) -> None:
    plan = view["plan"]
    status = plan["execution_status"]
    with ui.card(f"plan-{plan['remediation_id']}"):
        st.subheader(f"Remediation plan v{plan['plan_version']}")
        if flash := st.session_state.pop(f"plan-flash-{plan['remediation_id']}", None):
            st.success(flash)
        for note in approval_view.not_counted_notes(view):  # SPEC L5: why an approval does not count
            st.warning(note, icon=":material/group_off:")
        if status == "UNCERTAIN":
            st.error("EXECUTION UNCERTAIN - the outcome is unknown; it was NOT resent. A human must decide.")
        if not plan["executed"]:
            st.warning("NOT EXECUTED")
        target = plan.get("target") or {}
        st.markdown(ui.badge(plan["action_type"], tone_name="orange") + ui.badge(plan["recovery_scope"], tone_name="blue")
                    + ui.badge(plan["risk_level"], risk=True, label=f"{plan['risk_level']} risk")
                    + ui.badge(plan["approval_status"]) + ui.badge(status) + ui.badge(plan["verification_status"]),
                    unsafe_allow_html=True)
        left, right = st.columns([3, 2], gap="medium")
        with left:
            ui.kv([("Target", f"{target.get('dag_id')} / {target.get('dag_run_id')} / {target.get('task_id') or '*'}"),
                   ("Approvals", approval_view.approvals_line(view)),
                   ("Expires", f"{ui.short_time(plan['expires_at'])} UTC ({_expires_in(plan['expires_at'])} left)"),
                   ("Execution", f"{status} ({plan['execution_mode']})"),
                   ("Verification", f"{plan['verification_status']} ({plan['verification_depth']})")])
            ui.section("Task instances to clear", "checklist", "exactly these, nothing else")
            st.dataframe(plan["task_instances_to_clear"], width="stretch", hide_index=True)
            if view.get("cause_cleared"):
                ui.section("Why the cause is considered cleared", "fact_check",
                           "DIRECT observes the failed task or its exact dependency; INFERRED is capped at MEDIUM")
                st.dataframe([{"evidence": c["evidence_id"], "basis": c["basis"], "reliability": c["reliability"],
                               "stored copy": c.get("integrity", "-"), "what was observed": c["description"]}
                              for c in view["cause_cleared"]],
                             width="stretch", hide_index=True)
        with right:
            ui.section("Preconditions", "rule")
            for p in plan["preconditions"]:
                st.markdown(f"- {p['description']}")
            st.info(f"**Not reversible.** {plan['rollback_description']}", icon=":material/undo:")
        if plan.get("verification_result"):
            declared_checks_panel(plan["verification_result"])
            with st.expander("Verification result"):
                st.json(plan["verification_result"])

        open_plan = plan["approval_status"] == "PENDING" and status == "NOT_EXECUTED"
        may_act = may_approve and open_plan
        may_stop = (may_reject or may_approve) and open_plan  # SPEC L5: stopping a plan stays available
        if plan["conditions"] or may_act or may_stop:
            ui.section("Decision", "gavel", "approval is bound to this exact plan hash")
        if plan["conditions"]:
            st.caption("Tick each condition to confirm you have read and accept it.")
        acknowledged = [c["condition_id"] for c in plan["conditions"]
                        if st.checkbox(c["text"], key=f"ack-{plan['remediation_id']}-{c['condition_id']}")]
        all_ticked = len(acknowledged) == len(plan["conditions"])
        if may_act or may_stop:
            blocked_by = view.get("approval_blocked_by") or []  # Decision 5: never approve a plan that would block
            if may_act and blocked_by:
                st.warning("Approval is unavailable: " + "; ".join(blocked_by) + ". Reject stays available.",
                           icon=":material/block:")
            a, r = st.columns(2, gap="medium")
            if may_act and a.button("Approve this exact plan", key=f"approve-{plan['remediation_id']}",
                                    type="primary", icon=":material/check_circle:", width="stretch",
                                    disabled=bool(blocked_by) or not all_ticked,
                                    help=None if all_ticked else "Tick every condition above first."):
                body = {"plan_version": plan["plan_version"], "displayed_plan_hash": view["server_plan_hash"],
                        "conditions_acknowledged": acknowledged}
                if result := call(api.post, f"/remediation/{plan['remediation_id']}/approve", body):
                    st.session_state[f"plan-flash-{plan['remediation_id']}"] = approval_view.after_approval(result)
                    st.rerun()  # show the plan as it is now (approved, executed or waiting for another approver)
            reason = r.text_input("Rejection reason", key=f"reason-{plan['remediation_id']}",
                                  placeholder="Why should this plan not run?")
            if r.button("Reject", key=f"reject-{plan['remediation_id']}", icon=":material/block:", width="stretch"):
                if call(api.post, f"/remediation/{plan['remediation_id']}/reject", {"reason": reason}):
                    st.session_state[f"plan-flash-{plan['remediation_id']}"] = "Rejected."
                    st.rerun()
        elif plan["approval_status"] == "PENDING":
            st.caption("You are not an approver for this pipeline, so approve/reject is not available to you.")
        ui.section("Execution timeline", "timeline")
        ui.timeline([(e["event_type"].replace("_", " ").title(), e["actor"], ui.short_time(e["timestamp"]))
                     for e in audit if e.get("remediation_id") == plan["remediation_id"]])



# ----------------------------------------------------------------------------- guided fix (Phase 7)

ANSWER_LABELS = {
    "writes": {"append": "Appends rows", "overwrite": "Overwrites the target", "upsert": "Upserts by key",
               "merge": "Merges incrementally", "none": "Writes nothing (checks only)", "dont_know": "Don't know"},
    "repeat_safe": {"yes": "Yes, same result", "no": "No, it would duplicate or change data", "dont_know": "Don't know"},
    "state": {"watermark": "A watermark", "checkpoint": "A checkpoint", "none": "Nothing", "dont_know": "Don't know"},
    "overlap": {"allowed": "Allowed", "not_allowed": "Not allowed", "dont_know": "Don't know"},
}
QUESTIONS = {"writes": "How does it write?", "repeat_safe": "Safe to run twice?", "state": "What does it remember?",
             "overlap": "Two runs at once?"}


def platform_choices(api: TriageApi) -> dict[str, str]:
    """GET /platforms as {platform: label}. An API without that endpoint (older than SPEC Z3.2) offers Airflow only,
    quietly: this list only labels a choice, and the API refuses any platform it has no driver for."""
    try:
        listed = api.get("/platforms") or []
        offered = {p["platform"]: p["label"] for p in listed if p.get("platform") and p.get("label")}
    except Exception:  # noqa: BLE001 - presentation only
        offered = {}
    return offered or {"airflow": "Apache Airflow"}


def _connections(api: TriageApi) -> list[dict[str, Any]]:
    return call(api.get, "/airflow-connections") or []


def _connection_picker(conns: list[dict[str, Any]], key: str) -> dict[str, Any] | None:
    if not conns:
        return None
    by_id = {c["connection_id"]: c for c in conns}
    choice = st.selectbox("Connection", list(by_id), key=key,
                          format_func=lambda i: f"{by_id[i]['name']} · {i} · {by_id[i]['base_url']}"
                                                f"{' · FAKE AIRFLOW (DEMO)' if by_id[i].get('demo') else ''}")
    return by_id[choice]


def _remove_write_access(api: TriageApi, conn: dict[str, Any]) -> None:
    """SPEC B4: a HUMAN ADMIN removes a connection's write access (the API checks the role, gives a new credential
    version, BLOCKS every unexecuted plan of its pipelines and audits it). The viewer shows no confirm dialog, so a
    box must be ticked first."""
    cid = conn["connection_id"]
    name = conn.get("name") or cid
    confirm = st.checkbox(f"Remove the write access of {name}: every plan of its pipelines that has not run yet is "
                          "blocked, and healing stops until write access is saved again",
                          key=f"remove-write-confirm-{cid}")
    if st.button("Remove write access", key="remove-write", icon=":material/delete:"):
        if not confirm:
            st.warning("Tick the box above first: removing write access blocks the plans of this connection.")
        elif call(api.delete, f"/airflow-connections/{cid}/write-credentials") is not None:
            _saved_then_redraw(f"Removed the write access of {name}. Its read access, pipelines and incidents are "
                               "unchanged; plans that had not run are blocked.")


def _saved_then_redraw(message: str, write_check: dict[str, Any] | None = None,
                       setup_pipeline: str | None = None) -> None:
    """After a save, redraw the whole page so every card shows the new state (the connection list is drawn before
    the forms handle their submit); the message survives the redraw and is shown once at the top."""
    st.session_state["connect_flash"] = (message, write_check, setup_pipeline)
    st.rerun()


DAG_PAGE = 20  # DAGs per page on Connect a platform's import card (the API caps a page at 50)
AIRFLOW_VERSIONS = {"Airflow 2": "v1", "Airflow 3": "v2"}  # the REST API version each one serves


def _connect_or_ask_version(api: TriageApi, body: dict[str, Any]) -> dict[str, Any] | None:
    """POST /airflow-connections. When the API could not tell Airflow 2 from Airflow 3 (reason version_unknown),
    remember to ask for it instead of showing an error; every other refusal is shown by call()."""
    try:
        return api.post("/airflow-connections", body)
    except ApiError as exc:
        if exc.reason != "version_unknown":
            raise
        st.session_state["connect_choose_version"] = True
        st.session_state["connect_version_note"] = exc.detail
        return None


def _replace_read_card(api: TriageApi, conns: list[dict[str, Any]]) -> None:
    """SPEC B4: ENGINEER or ADMIN replace a connection's read credentials (an expired Airflow 3 token, a rotated
    password). The connection, its pipelines and incidents stay; the API checks the new credentials like Connect,
    refuses a 401 without changing anything, and BLOCKS the connection's unexecuted plans."""
    with ui.card("conn-read-replace"):
        ui.section("Replace read credentials", "key", "same connection; pipelines and incidents stay")
        conn = _connection_picker(conns, "read-conn")
        if not conn:
            return
        st.caption("Use this when the token has expired (Airflow 3 tokens last 24 hours by default) or the read "
                   "account's password changed. The Airflow URL and version stay the same: another Airflow is a new "
                   "connection. Any plan of this connection's pipelines that has not run yet is stopped.")
        mode = st.radio("New read access with", ["Username and password", "Token"], horizontal=True,
                        key="replace-read-mode", help="Airflow 3 accepts only a token (a JWT from its /auth/token).")
        with st.form("replace-read", border=False, clear_on_submit=True):
            username = password = token = ""
            if mode == "Token":
                token = st.text_input("New token", type="password", key="replace-read-token")
            else:
                username = st.text_input("New username", key="replace-read-username")
                password = st.text_input("New password", type="password", key="replace-read-password")
            st.caption(READ_ROLE)
            if st.form_submit_button("Replace read credentials", icon=":material/key:"):
                saved = call(api.put, f"/airflow-connections/{conn['connection_id']}/read-credentials",
                             {"username": username or None, "password": password or None, "token": token or None})
                if saved:
                    check = saved.get("read_check") or {}
                    _saved_then_redraw(f"Replaced the read credentials of {saved['name']} "
                                       f"({saved['connection_id']}): {check.get('detail') or 'saved'}.")


def _import_card(api: TriageApi, conns: list[dict[str, Any]]) -> None:
    """Import pipelines. Its own function so that a DAG list that cannot be read (for example a stored token
    that can no longer be decrypted) ends only this card, never the admin cards below it on the page."""
    with ui.card("conn-import"):
        ui.section("Import pipelines", "playlist_add", "only what the agent cannot read from Airflow is asked")
        conn = _connection_picker(conns, "import-conn")
        if not conn:
            return
        offset_key, refresh_key = f"dag-offset-{conn['connection_id']}", f"dag-refresh-{conn['connection_id']}"
        offset = st.session_state.get(offset_key, 0)
        refresh = st.session_state.pop(refresh_key, False)
        data = call(lambda: api.get(f"/airflow-connections/{conn['connection_id']}/dags", limit=DAG_PAGE,
                                    offset=offset, **({"refresh": "true"} if refresh else {})))
        if not data:
            return
        total, shown = data.get("total", 0), len(data.get("dags", []))
        nav = st.columns([3, 1, 1, 1], vertical_alignment="center")
        nav[0].caption(f"DAGs {offset + 1}–{offset + shown} of {total}" if shown else f"No DAGs on this page "
                       f"({total} in all)")
        nav[1].button("Previous", key=f"dag-prev-{conn['connection_id']}", disabled=offset == 0,
                      on_click=lambda: st.session_state.update({offset_key: max(0, offset - DAG_PAGE)}))
        nav[2].button("Next", key=f"dag-next-{conn['connection_id']}", disabled=offset + DAG_PAGE >= total,
                      on_click=lambda: st.session_state.update({offset_key: offset + DAG_PAGE}))
        nav[3].button("Refresh", key=f"dag-refresh-btn-{conn['connection_id']}", icon=":material/refresh:",
                      help="The list is reused for a minute; this reads Airflow again.",
                      on_click=lambda: st.session_state.update({refresh_key: True}))
        if data.get("skipped"):
            st.caption(f"{data['skipped']} DAG id(s) are not shown: they contain characters the agent does not "
                       "accept in an id.")
        if data.get("truncated"):
            st.warning(f"Only the first {total} DAGs are listed. Import the ones you need from these, or ask the "
                       "person who runs this agent.", icon=":material/warning:")
        help_text = data.get("questions", {})
        if data.get("marker_tip"):
            with st.expander("Make tasks eligible for automatic reruns (for DAG authors)", icon=":material/edit_note:"):
                st.info(data["marker_tip"], icon=":material/edit_note:")
        for dag in data["dags"]:
            status = ("registered" if dag["registered"] else
                      "registered with another connection" if dag["registered_elsewhere"] else "not registered")
            with st.expander(f"{dag['pipeline_id']} · {len(dag['task_ids'])} task(s) · {status}",
                             icon=":material/account_tree:"):
                st.caption("Answer per task. 'Don't know' is always fine: the agent then refuses to re-run that "
                           "task automatically. Healing stays off until an admin turns it on.")
                defaults = {t["task_id"]: t for t in dag.get("tasks") or []}
                if any(t.get("suggested") for t in defaults.values()):
                    st.caption("Some answers are suggested from the task's operator. A suggestion counts only when "
                               "you save; change it if it is not true.")
                with st.form(f"onboard-{dag['pipeline_id']}", border=False):
                    answers: dict[str, dict[str, str]] = {}
                    for task in dag["task_ids"]:
                        shown = defaults.get(task) or {}
                        st.markdown(f"**{task}**")
                        if shown.get("reason"):  # SPEC Z11.3: a suggestion, never saved by itself
                            st.caption(f"Suggested: {shown['reason']}.")
                        elif shown.get("custom_policy"):
                            st.caption("Its policy was set on Register Pipeline; saving these answers replaces it.")
                        start = shown.get("answers") or {}
                        cols = st.columns(4)
                        answers[task] = {
                            q: cols[i].selectbox(label, list(ANSWER_LABELS[q]),
                                                 index=list(ANSWER_LABELS[q]).index(start.get(q, "dont_know")),
                                                 format_func=ANSWER_LABELS[q].get, help=help_text.get(q),
                                                 key=f"q-{dag['pipeline_id']}-{task}-{q}")
                            for i, (q, label) in enumerate(QUESTIONS.items())}
                    if st.form_submit_button("Register this pipeline", type="primary"):
                        done = call(api.post, f"/airflow-connections/{conn['connection_id']}/pipelines",
                                    {"pipeline_id": dag["pipeline_id"], "answers": answers})
                        if done:
                            _saved_then_redraw(f"Registered {dag['pipeline_id']} (healing off). Its failures now "
                                               "show on Failed Runs. The agent can diagnose and guide; to let it "
                                               "fix failures after approval, a HUMAN ADMIN must turn healing on in "
                                               "Register Pipeline, and approvers and allowed actions must also be "
                                               "set there.", setup_pipeline=dag["pipeline_id"])


def page_connect(api: TriageApi) -> None:
    ui.page_header("Connect a platform", "Connect once. The agent only reads; healing needs separate admin-granted "
                   "write access and an approval for every plan.", "link")
    # Always drawn, empty or not: the message lives inside this one slot, so the cards below keep their positions
    # and Streamlit does not leave faded copies of them on screen while the page redraws after a save.
    flash_slot = st.container()
    flash = st.session_state.pop("connect_flash", None)
    warning = st.session_state.pop("connect_warning", None)
    if flash:
        with flash_slot:
            st.success(flash[0])
            if warning:
                st.warning(warning, icon=":material/warning:")
            _show_write_check(flash[1])
            if flash[2] and is_human_admin(api):  # navigation only (open_healing_settings)
                st.button("Set up healing", key="connect-setup-healing", icon=":material/settings:",
                          on_click=open_healing_settings, args=(flash[2],),
                          help="Opens Register Pipeline for this pipeline. Nothing changes until you save there.")
            elif flash[2] and is_human_engineer(api):
                healing_setup_request_form(api, flash[2], "connect")
    conns = _connections(api)
    left, right = st.columns([3, 2], gap="medium")
    with left, ui.card("conn-list"):
        ui.section("Your connections", "lan", f"{len(conns)} connected")
        if not conns:
            ui.empty("No Airflow connected yet", "Add one on the right. Read-only credentials are enough to diagnose.",
                     "link_off")
        for conn in conns:
            row, action = st.columns([5, 1], vertical_alignment="center")
            with row:
                ui.attention_row(
                    "cloud_done" if not conn.get("demo") else "science", "blue", conn["name"],
                    ui.badge(conn["environment"], tone_name="blue")
                    + ui.badge(conn["read_auth"], label=f"read: {conn['read_auth']}", tone_name="gray")
                    + ui.badge("write", label="write access" if conn["write_configured"] else "read only",
                               tone_name="orange" if conn["write_configured"] else "green")
                    + (ui.badge("demo", label="FAKE AIRFLOW (DEMO)", tone_name="amber") if conn.get("demo") else "")
                    + f"<code>{html.escape(conn['base_url'])}</code> · "
                    + (f"web <code>{html.escape(conn['web_url'])}</code> · " if conn.get("web_url") else "")
                    + f"added by {html.escape(conn['created_by'])}")
            if action.button("Test", key=f"test-{conn['connection_id']}", icon=":material/network_check:"):
                result = call(api.post, f"/airflow-connections/{conn['connection_id']}/test", {})
                if result and result.get("status") == "verified":
                    version = f" (Airflow {result['airflow_version']})" if result.get("airflow_version") else ""
                    st.toast(f"Connected{version}: {result.get('detail')}", icon=":material/check_circle:")
                elif result and result.get("status") == "warning":
                    st.warning(f"{result.get('detail')}.", icon=":material/warning:")
                elif result:
                    st.error(f"Connection test failed: {result.get('detail')}.")
    with right, ui.card("conn-add"):
        ui.section("Add a connection", "add_link")
        choose_version = st.session_state.get("connect_choose_version", False)
        if choose_version:  # shown only after the API could not tell Airflow 2 from Airflow 3
            st.warning(st.session_state.get("connect_version_note") or "Choose Airflow 2 or Airflow 3.",
                       icon=":material/help:")
        offered = platform_choices(api)  # SPEC Z3.2: only the platforms this build has a driver for
        platform = st.selectbox("Platform", list(offered), format_func=offered.get, key="connect-platform",
                                disabled=len(offered) == 1,
                                help="The platforms this agent can connect to. More are added one at a time.")
        # outside the form: a form redraws only on submit, so inside it the Token field never appeared
        mode = st.radio("Read access with", ["Username and password", "Token"], horizontal=True,
                        key="connect-read-mode", help="Airflow 3 accepts only a token (a JWT from its /auth/token).")
        with st.form("connect-airflow", border=False, clear_on_submit=True):
            name = st.text_input("Name", placeholder="Ravi's production Airflow")
            version_label = (st.radio("Airflow version", list(AIRFLOW_VERSIONS), horizontal=True,
                                      help="Asked only because the version could not be detected.")
                             if choose_version else None)
            base_url = st.text_input("Airflow URL", placeholder="https://airflow.example.com",
                                     help="Only http/https. Internal hosts must be listed in AIRFLOW_ALLOWED_HOSTS. "
                                          "In DEMO MODE, http://fake-airflow is the built-in FAKE AIRFLOW (DEMO).")
            web_url = st.text_input("Airflow web address (optional)", placeholder="same as the Airflow URL",
                                    help="Only if people open Airflow in a browser at a different address (e.g. "
                                         "behind a proxy). Used only for links on Solution cards; never fetched.")
            environment = st.selectbox("Environment", ["production", "staging", "development"])
            username = password = token = ""
            if mode == "Token":
                token = st.text_input("Token", type="password")
            else:
                username = st.text_input("Username")
                password = st.text_input("Password", type="password")
            st.caption(READ_ROLE)
            st.caption("Typed values are encrypted at rest and never "
                       "shown again, logged, or sent to the AI.")
            if st.form_submit_button("Connect", type="primary", icon=":material/link:"):
                body = {"name": name, "base_url": base_url, "environment": environment,
                        "web_url": web_url or None, "platform": platform,
                        "username": username or None, "password": password or None, "token": token or None}
                if version_label:  # otherwise the API detects Airflow 2 or 3 itself
                    body["api_version"] = AIRFLOW_VERSIONS[version_label]
                created = call(_connect_or_ask_version, api, body)
                if created is None and st.session_state.get("connect_choose_version") and not choose_version:
                    st.rerun()  # show the version choice
                if created:
                    st.session_state.pop("connect_choose_version", None)
                    st.session_state.pop("connect_version_note", None)
                    check = created.get("read_check") or {}
                    if check.get("status") == "verified":
                        _saved_then_redraw(f"Connected {created['name']} ({created['connection_id']}): "
                                           f"{check.get('detail')}. Now import its DAGs below.")
                    else:  # saved; a refusal (401/403) is an error instead and saves nothing
                        st.session_state["connect_warning"] = (
                            check.get("detail") + "." if check.get("status") == "warning" else
                            f"The credentials could not be checked: {check.get('detail')}. Use Test when Airflow "
                            "can be reached.")
                        _saved_then_redraw(f"Saved {created['name']} ({created['connection_id']}).")

    if not conns:
        return
    _import_card(api, conns)
    _replace_read_card(api, conns)

    if not is_human_admin(api):
        st.caption("A HUMAN ADMIN sets write access, AI use and the web address for links on this page.")
        return
    with ui.card("conn-write", danger=True):
        ui.section("Write access for healing", "admin_panel_settings", "HUMAN ADMIN only")
        st.caption("Separate credentials that may only clear task instances, never the read account. Without them "
                   "the agent can diagnose and guide, but never re-run anything. Stored encrypted; never shown again. "
                   "In LIVE, saving them asks Airflow for one dry-run clear preview as the write user (nothing "
                   "changes), so a user that may not clear is refused here instead of at Accept & fix.")
        conn = _connection_picker(conns, "write-conn")
        st.caption(write_role((conn or {}).get("api_version")))
        st.warning(WRITE_WARNING, icon=":material/warning:")
        with st.form("write-creds", border=False, clear_on_submit=True):
            w_user = st.text_input("Write username")
            w_pass = st.text_input("Write password", type="password")
            w_token = st.text_input("or write token", type="password")
            if st.form_submit_button("Save write access") and conn:
                saved = call(api.put, f"/airflow-connections/{conn['connection_id']}/write-credentials",
                             {"username": w_user or None, "password": w_pass or None, "token": w_token or None})
                if saved:
                    _saved_then_redraw(saved.get("note", "Saved."), saved.get("write_check"))
        if conn and st.button("Test write access", key="test-write", icon=":material/verified_user:"):
            _show_write_check(call(api.post, f"/airflow-connections/{conn['connection_id']}/test-write", {}))
        if conn and conn.get("write_configured"):
            _remove_write_access(api, conn)

    with ui.card("conn-ai"):
        ui.section("AI use for this connection", "smart_toy", "HUMAN ADMIN only; off by default")
        conn = _connection_picker(conns, "ai-conn")
        if conn:
            on = bool(conn.get("llm_consent"))
            st.caption(("On: this connection's masked evidence may be sent to the configured AI model when a failure "
                        "is diagnosed." if on else
                        "Off: nothing from this connection is sent to any AI model. Diagnosis uses the agent's "
                        "deterministic rules only, and reports say \"AI not used: no consent for this connection\".")
                       + " Rerun safety, confidence, the plan and approval never depend on the AI.")
            if on:
                st.caption("Turning it off stops every later request at once. What was already sent cannot be "
                           "recalled from the provider, and reports already made are not changed.")
            if st.button("Turn AI use off" if on else "Allow AI use", key=f"ai-{conn['connection_id']}",
                         icon=":material/smart_toy:"):
                done = call(api.put, f"/airflow-connections/{conn['connection_id']}/llm-consent",
                            {"llm_consent": not on})
                if done:
                    _saved_then_redraw(done["note"])

    with ui.card("conn-web"):
        ui.section("Web address for links", "open_in_new", "HUMAN ADMIN only")
        st.caption("Solution cards link to the failed task's log and the right Airflow page. They use the Airflow URL "
                   "unless people open Airflow at a different address. Leave empty to use the Airflow URL.")
        conn = _connection_picker(conns, "web-conn")
        with st.form("web-url", border=False):
            new_web = st.text_input("Airflow web address", value=(conn or {}).get("web_url") or "",
                                    placeholder="http://localhost:8080", key=f"web-{(conn or {}).get('connection_id')}")
            if st.form_submit_button("Save web address") and conn:
                saved = call(api.put, f"/airflow-connections/{conn['connection_id']}/web-url",
                             {"web_url": new_web.strip() or None})
                if saved:
                    _saved_then_redraw(f"Links for {saved['name']} now open "
                                       f"{saved.get('web_url') or saved['base_url']}.")

    _delete_card(api, conns)


def _delete_card(api: TriageApi, conns: list[dict[str, Any]]) -> None:
    """SPEC Part X: HUMAN ADMIN only (the API enforces it too). Says what will happen, needs the exact name typed, and
    is disabled while a recovery is in flight. Pressing it is the only thing that sends the request."""
    with ui.card("conn-delete", danger=True):
        ui.section("Delete a connection", "delete_forever", "HUMAN ADMIN only; cannot be undone")
        conn = _connection_picker(conns, "delete-conn-pick")
        if not conn:
            return
        p = connection_delete.preview(conn["connection_id"], call(api.get, "/pipelines") or [],
                                      call(api.get, "/incidents") or [])
        with st.expander("What deleting a connection does", icon=":material/warning:"):
            st.warning("\n".join(f"- {line}" for line in connection_delete.consequences(p)), icon=":material/warning:")
        blocked = connection_delete.in_flight_reason(p)
        if blocked:
            st.error(blocked)
        st.caption("To confirm, type this connection's name exactly:")
        st.code(conn["name"], language=None)  # shown inert: a name is free text
        typed = st.text_input("Connection name", key="delete-confirm", label_visibility="collapsed")
        ok = connection_delete.confirmed(typed, conn["name"]) and not blocked
        if st.button("Delete connection", key="delete-conn", type="primary", icon=":material/delete_forever:",
                     disabled=not ok):
            done = call(api.delete, f"/airflow-connections/{conn['connection_id']}")
            if done:
                st.session_state.pop("delete-confirm", None)
                _saved_then_redraw(f"Deleted {conn['name']}: {len(done['pipelines_unregistered'])} pipeline(s) "
                                   f"unregistered, {len(done['plans_blocked'])} plan(s) blocked. Its incidents stay "
                                   "readable.")


def _show_write_check(check: dict[str, Any] | None) -> None:
    """The SPEC B4 write-access check result: verified, or not verified with the reason (refusals are errors)."""
    if not check:
        return
    where = f" ({check['dag_id']}, run {check['dag_run_id']})" if check.get("dag_id") and check.get("dag_run_id") else ""
    if check["status"] == "verified":
        st.success(f"Write access verified{where}: {check['detail']}.")
    elif check["status"] == "refused":
        st.error(f"Write access refused{where}: {check['detail']}.")
    else:
        st.warning(f"Write access not verified: {check['detail']}.")


def _diagnose(api: TriageApi, pipeline_id: str, run_id: str, task_id: str) -> None:
    result = call(api.post, "/triage", {"pipeline_id": pipeline_id,
                                        "airflow_ref": {"dag_run_id": run_id, "task_id": task_id}})
    if result:
        go_to("Incident Details", result["incident_id"])


def page_failed_runs(api: TriageApi) -> None:
    ui.page_header("Failed Runs", "Failed runs of your registered pipelines, read live from Airflow. Diagnose "
                   "reads only; nothing is changed.", "running_with_errors")
    conns = _connections(api)
    if not conns:
        with ui.card("fr-empty"):
            ui.empty("No Airflow connected", "Connect one on Connect a platform first.", "link_off")
        st.button("Connect a platform", on_click=go_to, args=("Connect a platform",), type="primary")
        return
    top, refresh = st.columns([4, 1], vertical_alignment="bottom")
    with top:
        conn = _connection_picker(conns, "fr-conn")
    refresh.button("Refresh", icon=":material/refresh:", width="stretch")
    page_size = 20
    page_no = st.session_state.get("fr-page", 0)
    try:
        data = api.get(f"/airflow-connections/{conn['connection_id']}/failed-runs", limit=page_size,
                       offset=page_no * page_size)
    except ApiError as exc:
        if exc.status == 429:
            st.warning("Airflow was asked too often; wait a minute and refresh.")
        elif exc.status == 401 and st.session_state.get("token"):
            sign_out_locally("Your session expired or was revoked. Please sign in again.")
            st.rerun()
        else:
            st.error(exc.describe(API_URL))
        return
    except Exception as exc:
        st.error(unreachable_text(exc))
        return
    with ui.card("fr-list"):
        ui.section("Failed runs", "error", f"{data['total']} run(s) · read {ui.short_time(data['read_at'])} UTC"
                   + (" · FAKE AIRFLOW (DEMO)" if data.get("demo") else ""))
        for err in data.get("errors", []):
            st.warning(f"Could not read: {err}")
        if not data["items"]:
            ui.empty("No failed runs", "Every registered pipeline's recent runs look fine. Only registered pipelines "
                     "are shown (import more on Connect a platform).", "check_circle")
        for item in data["items"]:
            row, actions = st.columns([3, 2], vertical_alignment="center")
            with row:
                ui.attention_row(
                    "error", "red", f"{item['pipeline_id']} · {item['dag_run_id']}",
                    ui.badge("failed", label=f"{len(item['failed_tasks'])} failed task(s)", tone_name="red")
                    + (ui.badge(item.get("latest_state") or "incident",
                                label=f"incident {item.get('latest_state') or 'open'}"
                                + (" (dry run complete)" if item.get("latest_dry_run_complete") else ""),
                                tone_name="blue" if item.get("latest_dry_run_complete") else None)
                       if item["incident_exists"] else "")
                    + f"failed at {html.escape(ui.short_time(item['failed_at']))} UTC · tasks "
                    + html.escape(", ".join(item["failed_tasks"])))
            with actions:
                for task in item["failed_tasks"]:
                    if item["incident_exists"]:
                        st.button(f"Open incident ({task})", key=f"open-{item['dag_run_id']}-{task}", on_click=go_to,
                                  args=("Incident Details", item.get("latest_incident_id") or item["incident_ids"][0]),
                                  width="stretch")
                        if item.get("can_retriage"):  # the newest incident has no active plan (SPEC Part N)
                            st.button(f"Diagnose {task} again", key=f"rediag-{item['dag_run_id']}-{task}",
                                      icon=":material/restart_alt:", on_click=_diagnose, width="stretch",
                                      args=(api, item["pipeline_id"], item["dag_run_id"], task),
                                      help="Opens a new incident with fresh evidence; the old one is marked superseded.")
                        elif item.get("retriage_note"):
                            st.caption(item["retriage_note"])
                    else:
                        st.button(f"Diagnose {task}", key=f"diag-{item['dag_run_id']}-{task}", type="primary",
                                  icon=":material/troubleshoot:", on_click=_diagnose, width="stretch",
                                  args=(api, item["pipeline_id"], item["dag_run_id"], task))
        pages = max(1, -(-data["total"] // page_size))
        if pages > 1:
            st.session_state["fr-page"] = st.number_input("Page", 1, pages, page_no + 1) - 1


# ----------------------------------------------------------------------------- solution card + tracker


def progress_tracker(api: TriageApi, incident_id: str) -> None:
    progress = call(api.get, f"/incidents/{incident_id}/progress")
    if not progress:
        return
    if progress.get("dry_run"):
        st.markdown(ui.badge("DRY RUN", tone_name="gray", label="DRY RUN: nothing was sent to Airflow"),
                    unsafe_allow_html=True)
    ui.stepper(progress["stages"])
    o = progress["outcome"]
    ui.outcome(o["title"], o["what_happened"], o["what_you_can_do"], o["tone"])
    if progress["healthy"]:
        st.caption(progress["verification_caveat"])


@st.dialog("Accept & fix: confirm the exact plan", width="large")
def accept_dialog(api: TriageApi, solution: dict[str, Any]) -> None:
    view = solution["plan"]
    plan = view["plan"]
    target = plan.get("target") or {}
    st.markdown(ui.badge(plan["action_type"], tone_name="orange") + ui.badge(plan["recovery_scope"], tone_name="blue")
                + ui.badge(plan["risk_level"], risk=True, label=f"{plan['risk_level']} risk"), unsafe_allow_html=True)
    ui.kv([("Run", f"{target.get('dag_id')} / {target.get('dag_run_id')}"),
           ("Plan hash", f"{view['server_plan_hash'][:16]}…"),
           ("Approvals", approval_view.approvals_line(view)),
           ("Expires", f"in {_expires_in(plan['expires_at'])}")])
    ui.section("Exactly these task instances, nothing else", "checklist")
    st.dataframe(plan["task_instances_to_clear"], width="stretch", hide_index=True)
    st.info(solution["card"]["what_happens_if_accepted"], icon=":material/info:")
    healing_off = solution.get("healing_off_reasons") or []
    if healing_off:
        # SPEC L5: approval is refused while policy would block the plan; nothing is recorded
        st.warning("Approval is refused while healing is off (" + "; ".join(healing_off) + "). Nothing is recorded "
                   "and nothing in Airflow changes.", icon=":material/block:")
    elif solution.get("dry_run"):
        st.warning("DRY_RUN: the agent will only record what it would have cleared. Nothing in Airflow changes.")
    acknowledged = [c["condition_id"] for c in plan["conditions"]
                    if st.checkbox(f"I confirm: {c['text']}", key=f"dlg-ack-{c['condition_id']}")]
    if view["approvals_required"] > 1:
        st.caption("HIGH risk: after your approval the plan waits for a second approver.")
    for note in approval_view.not_counted_notes(view):  # SPEC L5: why an approval does not count
        st.warning(note, icon=":material/group_off:")
    ok = len(acknowledged) == len(plan["conditions"])
    if st.button("Approve this exact plan and fix", type="primary", disabled=not ok, icon=":material/check_circle:"):
        body = {"plan_version": plan["plan_version"], "displayed_plan_hash": view["server_plan_hash"],
                "conditions_acknowledged": acknowledged}
        result = call(api.post, solution["card"]["primary_action"]["endpoint"], body)
        if result:
            if not result["complete"]:
                next_step = approval_view.after_approval(result).removeprefix("Approval recorded. ")
            elif healing_off:
                next_step = "Healing is turned off, so nothing will run. The tracker shows the block reason."
            elif solution.get("dry_run"):
                next_step = "DRY_RUN: the agent records what it would clear; nothing in Airflow changes."
            else:
                next_step = "The agent checks policy, re-checks Airflow, clears exactly these tasks and verifies."
            st.session_state["accept_result"] = "Approved. " + next_step
            st.rerun()


def _show_check(check: dict[str, Any]) -> None:
    st.markdown(ui.badge(check["verdict"]) + html.escape(check["summary"]), unsafe_allow_html=True)
    if check.get("looked_for"):
        st.markdown(f"- **Looked for:** {check['looked_for']}")
    if check.get("found"):
        st.markdown(f"- **Found:** {check['found']}")
    for line in check.get("checked", []):
        st.markdown(f"- :material/search: {line}")
    for line in check.get("still_unknown", []):
        st.markdown(f"- :material/help: {line}")


def airflow_links(solution: dict[str, Any]) -> None:
    """Phase 2.4: buttons that open the person's own Airflow (they sign in there; the agent never opens them)."""
    links = solution.get("airflow_links") or []
    if not links:
        if solution.get("airflow_links_note"):
            st.caption(f":material/link_off: {solution['airflow_links_note']}")
        return
    ui.section("Open in Airflow", "open_in_new", "your own Airflow account; opens in a new tab")
    cols = st.columns(min(len(links), 3))
    for n, link in enumerate(links):
        cols[n % len(cols)].link_button(link["label"], link["url"], help=link["why"], icon=":material/open_in_new:",
                                        use_container_width=True)


def failing_code_section(failing: dict[str, Any] | None) -> None:
    """SPEC Part H: where the error occurred in the DAG file. The label (file and function names come from the log) is
    plain text and the excerpt is a code block: nothing from the DAG file is ever rendered as Markdown or HTML."""
    if not failing:
        return
    ui.section(failing["title"], "location_on", "read from Airflow, read-only")
    st.text(failing_code_line(failing))
    if failing.get("code"):
        st.code(failing["code"], language=None)
    st.text(failing["note"])




def may_diagnose(api: TriageApi) -> bool:
    """Diagnose (POST /triage) needs ENGINEER or ADMIN; shown only to them. The API enforces it regardless."""
    roles = (call(api.get, "/me") or {}).get("roles") or []
    return bool({"ENGINEER", "ADMIN"} & set(roles))


def _diagnose_again(api: TriageApi, report: dict[str, Any]) -> None:
    """The same read-only request as Failed Runs' "Diagnose <task> again", for this incident's own run and task."""
    result = call(api.post, "/triage", {"pipeline_id": report["pipeline_id"],
                                        "airflow_ref": {"dag_run_id": report["platform_run_id"],
                                                        "task_id": report["task_id"]}})
    if result and result.get("retriage_refused"):
        st.session_state["diagnose_again_refused"] = f"Diagnose again was refused: {result['reason']}."
    elif result:
        go_to("Incident Details", result["incident_id"])


def diagnose_again_section(api: TriageApi, solution: dict[str, Any], report: dict[str, Any]) -> None:
    reasons = solution.get("healing_off_reasons") or []
    if reasons:
        st.warning("This plan cannot run: " + "; ".join(reasons) + ".", icon=":material/block:")
    if refused := st.session_state.pop("diagnose_again_refused", None):
        st.warning(refused, icon=":material/block:")
    if report.get("platform") != "airflow" or not report.get("platform_run_id") or not report.get("task_id"):
        return
    if may_diagnose(api):
        st.button("Diagnose again", icon=":material/restart_alt:", on_click=_diagnose_again, args=(api, report),
                  help="Reads the failed run again and opens a new incident under the current settings; this one "
                       "is marked superseded. Nothing is approved, cleared or changed.")


def solution_card(api: TriageApi, incident_id: str, report: dict[str, Any]) -> None:
    try:
        solution = api.get(f"/incidents/{incident_id}/solution")
    except ApiError as exc:
        if exc.status == 404 and not exc.route_missing:
            ui.empty("No solution card", "This incident was diagnosed before solution cards existed.", "lightbulb")
            return
        st.error(exc.describe(API_URL))
        return
    card = solution["card"]
    if msg := st.session_state.pop("accept_result", None):
        st.success(msg)
    with ui.card("solution"):
        st.markdown(f"<div class='tr-row-title' style='font-size:19px'>{html.escape(card['headline'])}</div>"
                    + ui.badge(card["fix_type"], label=card["fix_type"].replace("_", " ").title())
                    + ui.badge(card["root_cause_confidence"], label=f"cause {card['root_cause_confidence']}")
                    + ui.badge(card["remediation_confidence"], label=f"fix {card['remediation_confidence']}")
                    + ui.badge(card["rerun_safety"], label=f"rerun {card['rerun_safety']}"), unsafe_allow_html=True)
        ui.section("What broke and why", "help")
        st.markdown(html.escape(card["plain_cause"]["text"]) + ui.cites(card["plain_cause"]["evidence_ids"]),
                    unsafe_allow_html=True)
        failing_code_section(card.get("failing_code"))
        ui.section("How to fix it", "format_list_numbered")
        for n, step in enumerate(card["steps"], start=1):
            st.markdown(f"**{n}.** {html.escape(step['text'])}" + ui.cites(step["evidence_ids"]),
                        unsafe_allow_html=True)
        airflow_links(solution)
        change = card.get("suggested_change")
        if change:
            ui.section("Suggested change", "code", change["label"])
            st.code(change["text"], language=change.get("language") or ("text" if change["kind"] != "code" else None))
        elif card.get("suggested_change_suppressed"):
            st.caption(f":material/shield: No change is suggested: {card['suggested_change_suppressed']}.")
        if solution.get("incident_state") != "AWAITING_FIX_CONFIRMATION":  # a fix was reported: the tracker says what now
            ui.section("If you accept", "bolt", "written by code from the plan, not by the AI")
            st.info(card["what_happens_if_accepted"], icon=":material/info:")
        cols = st.columns(2)
        with cols[0].expander("What the agent will not do", icon=":material/do_not_disturb_on:"):
            for item in card["what_the_agent_will_not_do"]:
                st.markdown(f"- {item}")
        with cols[1].expander("Risks", icon=":material/warning:"):
            for risk in card["risks"]:
                st.markdown(f"- {risk}")
        if card.get("llm_written"):
            st.caption("AI-written: " + ", ".join(card["llm_written"]) + ". Facts about the plan are rendered by code. "
                       + " ".join(card.get("limitations", [])))

        action = card.get("primary_action")
        if solution.get("connection_deleted"):  # SPEC Part X: only closing is still possible
            st.info("This incident's Airflow connection was deleted, so the agent can no longer read or re-run "
                    "anything for it. It stays readable; an engineer or admin can still close it on Review & actions.",
                    icon=":material/link_off:")
            return
        if solution.get("healing_not_set_up"):  # SPEC Part P: a rerun would help, but this pipeline cannot heal yet
            if is_human_admin(api):
                st.button("Set up healing", key="card-setup-healing-missing", icon=":material/settings:",
                          on_click=open_healing_settings, args=(report["pipeline_id"],),
                          help="Opens this pipeline's healing settings. The healing checklist on Pipelines says "
                               "what else is missing (for example write access on Connect a platform).")
            elif is_human_engineer(api):
                healing_setup_request_form(api, report["pipeline_id"], "card-missing")
        if solution.get("can_diagnose_again"):  # the server's own re-triage rule (SPEC Part N)
            diagnose_again_section(api, solution, report)
        elif solution.get("diagnose_again_note"):
            st.caption("Diagnose again is not offered: " + solution["diagnose_again_note"] + ".")
        if action is None or solution.get("healing_not_set_up"):
            return
        label = action["label"]
        if label in ("Accept & fix", "Request approval"):
            # Decision 5: nobody is asked to approve (or to ask for approval of) a plan that would be blocked; the
            # reason is shown instead. An ADMIN, who never approves (SPEC L5), still sees it and can set up healing.
            blocked_by = solution.get("healing_off_reasons") or []
            if blocked_by:
                st.warning("Accept & fix is unavailable: " + "; ".join(blocked_by) + ".", icon=":material/block:")
                if any("pipeline" in reason for reason in blocked_by):
                    # A pointer after the full reasons, never instead of them. Navigation only (open_healing_settings).
                    after = ("Saved changes do not apply to this plan: after saving, come back to this incident and "
                             "use Diagnose again (ENGINEER or ADMIN) to diagnose the run under the new settings.")
                    if is_human_admin(api):
                        st.caption("You can change the pipeline's healing settings in Register Pipeline. " + after)
                        st.button("Set up healing", key="card-setup-healing", icon=":material/settings:",
                                  on_click=open_healing_settings, args=(report["pipeline_id"],),
                                  help="Opens Register Pipeline for this pipeline. Nothing changes until you save.")
                    else:
                        st.caption("Ask an admin to change the pipeline's healing settings in Register Pipeline. "
                                   + after)
                if not is_human_admin(api) and is_human_engineer(api):
                    healing_setup_request_form(api, report["pipeline_id"], "card")
            if label == "Accept & fix":
                if st.button("Accept & fix", type="primary", icon=":material/build_circle:",
                             disabled=bool(blocked_by),
                             help="Unavailable while the plan would be blocked" if blocked_by else None):
                    accept_dialog(api, solution)
            else:
                # why this person cannot approve (e.g. added as an approver after the diagnosis), from the server
                st.caption(solution.get("approve_refusal") or "You are not an approver for this pipeline.")
                # asking the approvers to look changes nothing, so it stays available (Decision 5)
                if st.button("Request approval", type="primary", icon=":material/notifications:"):
                    result = call(api.post, action["endpoint"], {})
                    if result:
                        st.success(f"Approvers notified: {', '.join(result['notified']) or 'none listed'}. "
                                   "Nothing runs until one of them approves.")
        elif label == "I applied the fix":
            with st.form("fix-applied", border=False):
                note = st.text_area("What did you change?", placeholder="Restored crm.orders.amount_usd in the "
                                    "source view and triggered a test run.")
                if st.form_submit_button("I applied the fix", type="primary"):
                    if not note.strip():
                        st.error("Describe the change first.")
                    else:
                        result = call(api.post, action["endpoint"], {"note": note})
                        if result:
                            st.session_state[f"check-{incident_id}"] = result["check"]
                            st.rerun()
        elif label == "Re-check":
            if st.button("Re-check", type="primary", icon=":material/refresh:"):
                result = call(api.post, action["endpoint"], {})
                if result:
                    st.session_state[f"check-{incident_id}"] = result["check"]
                    st.rerun()
        if check := st.session_state.get(f"check-{incident_id}"):
            ui.section("Last re-check", "fact_check")
            _show_check(check)


def page_incident(api: TriageApi) -> None:
    ui.page_header("Incident Details", "Diagnosis, evidence, rerun safety and the remediation decision.",
                   "description")
    incident_id = _incident_picker(api)
    if not incident_id:
        return
    report = call(api.get, f"/triage/{incident_id}")
    if not report:
        return
    listing = call(api.get, "/approvals/pending") or []
    pending = {v["plan"]["remediation_id"]: v["caller_may_approve"] for v in listing}
    stoppable = {v["plan"]["remediation_id"]: v.get("caller_may_reject", False) for v in listing}
    progress = call(api.get, f"/incidents/{incident_id}/progress") or {}
    dry_run_complete = progress.get("dry_run", False)
    with ui.card("incident-summary"):
        st.markdown(f"<div class='tr-row-title' style='font-size:18px'>{html.escape(report['pipeline_id'])} · "
                    f"{html.escape(report['task_id'] or '-')}</div>"
                    + ui.state_badge(report["incident_state"], dry_run_complete)
                    + (ui.badge(report["remediation_class"])
                       if "class" in incident_badges(report["incident_state"], report["remediation_class"]) else "")
                    + ui.badge(report["failure_category"], tone_name="blue") + ui.badge(report["status"])
                    + ui.badge(report["llm_mode"], label=f"LLM {report['llm_mode']}", tone_name="gray"),
                    unsafe_allow_html=True)
        ui.kv([("Platform", report["platform"]), ("Execution", report["execution_id"]),
               ("Subcategory", report.get("failure_subcategory") or "-"),
               ("State mechanism", report["state_mechanism"]), ("Created", f"{ui.short_time(report['created_at'])} UTC")])
        audit = (call(api.get, f"/incidents/{incident_id}/audit") or {}).get("events", [])
        st.download_button("Download report (Markdown)", icon=":material/download:",
                           data=incident_markdown({**report, "dry_run_complete": dry_run_complete}, audit, _server_now().strftime("%Y-%m-%d %H:%M")),
                           file_name=f"incident-{incident_id}.md", mime="text/markdown")
    trio = st.columns(3)
    trio[0].metric("Root-cause confidence", report["confidence"],
                   help=explain("Root-cause confidence", report["confidence"]))
    trio[1].metric("Remediation confidence", report["remediation_confidence"],
                   help=explain("Remediation confidence", report["remediation_confidence"]))
    trio[2].metric("Rerun safety", report["rerun_safety"], help=explain("Rerun safety", report["rerun_safety"]))

    remediation = call(api.get, f"/incidents/{incident_id}/remediation") or {}
    with ui.card("tracker"):
        ui.section("Progress", "route", "refreshes by itself while the agent is working")
        active = progress.get("active", False)
        st.fragment(run_every=4 if active else None)(progress_tracker)(api, incident_id)
    solution_tab, summary, evidence_tab, safety, plans_tab, review = st.tabs(
        ["Solution", "Summary", "Evidence trail", "Rerun safety", f"Remediation ({len(remediation.get('plans', []))})",
         "Review & actions"])
    with solution_tab:
        solution_card(api, incident_id, report)
    with summary, ui.card("incident-diagnosis"):
        st.subheader(f"Remediation class: {report['remediation_class']}")
        if report["remediation_class"] in GLOSSARY:
            st.caption(GLOSSARY[report["remediation_class"]])
        ui.kv([("Root cause", report["root_cause"]["text"]),
               ("Primary failure", report["primary_failure"]["text"]),
               ("Suggested fix", ui.Html(html.escape(report["suggested_fix"]["claim"]["text"]) + " "
                                         + ui.badge("not executed", tone_name="gray"))),
               ("Impact", report.get("impact") or "-"),
               ("Missing evidence", ", ".join(report["missing_evidence"]) or "none")])
        if report["downstream_symptoms"]:
            ui.section("Downstream symptoms", "account_tree")
            for symptom in report["downstream_symptoms"]:
                st.markdown(f"- {symptom['text']}")
        if report["limitations"]:
            ui.section("Limitations", "info")
            for limitation in report["limitations"]:
                st.markdown(f"- {limitation}")
    with summary, ui.card("incident-similar"):
        similar = (call(api.get, f"/incidents/{incident_id}/similar") or {}).get("similar", [])
        ui.section("Similar past incidents", "history", "reference only · never evidence")
        if not similar:
            st.caption("No earlier incident with the same task or failure category.")
        else:
            st.dataframe([{"incident": s["incident_id"], "pipeline": s["pipeline_id"], "task": s["task_id"],
                           "category": s["failure_category"], "class": s["remediation_class"],
                           "state": ui.state_dot(s["incident_state"], s.get("dry_run_complete")),
                           "verified fix": "yes" if s.get("verified_fix") else "no",
                           "engineer said": s["feedback_status"] or "-",
                           "actual root cause": s["actual_root_cause"] or "-", "match": ", ".join(s["match"]),
                           "created": ui.short_time(s["created_at"])} for s in similar],
                         width="stretch", hide_index=True)
            st.caption("Past diagnoses and engineer feedback help you judge this one. They are not used by the "
                       "agent's confidence, rerun-safety or remediation logic.")
    with evidence_tab, ui.card("incident-evidence"):
        ui.section("Hypothesis → Tool → Evidence → Decision", "manage_search")
        st.dataframe([{"hypothesis": t["hypothesis_id"], "tool": t["tool"], "evidence": ", ".join(t["evidence_ids"]),
                       "decision": t["decision"]} for t in report["tool_calls"]], width="stretch", hide_index=True)
        ui.section("Rejected hypotheses", "do_not_disturb_on")
        if report["rejected_hypotheses"]:
            st.dataframe(report["rejected_hypotheses"], width="stretch", hide_index=True)
        else:
            st.caption("None.")
        st.button("Open in Evidence Explorer", on_click=go_to, args=("Evidence Explorer", incident_id),
                  icon=":material/search:")
    with safety, ui.card("incident-safety"):
        st.markdown(ui.badge(report["rerun_safety"]) + html.escape(report["rerun_safety_reason"]),
                    unsafe_allow_html=True)
        trace = [{k: ("" if v is None else v) for k, v in row.items()} for row in report["rerun_safety_rule_trace"]]
        deciding = [row for row in trace if row.get("matched")]
        ui.section("Rules that decided", "rule", "the most conservative outcome wins")
        if deciding:
            st.dataframe(deciding, width="stretch", hide_index=True)
        else:
            st.caption("No rule matched.")
        with st.expander("All rerun-safety rules"):
            st.dataframe(trace, width="stretch", hide_index=True)
    with plans_tab:
        if not remediation.get("plans"):
            with ui.card("no-plan"):
                ui.empty("No executable plan", f"Remediation class is {report['remediation_class']}; nothing can be "
                         "executed for this incident.", "block")
        for view in remediation.get("plans", []):
            remediation_panel(api, view, pending.get(view["plan"]["remediation_id"], False), audit,
                              may_reject=stoppable.get(view["plan"]["remediation_id"], False))
    with review:
        if not may_diagnose(api):
            st.caption("An engineer or admin can review this diagnosis, report a fix or close the incident.")
            return
        left, right = st.columns(2, gap="medium")
        with left, ui.card("review-feedback"):
            ui.section("Was the diagnosis right?", "rate_review")
            with st.form("feedback", border=False):
                verdict = st.selectbox("Diagnosis was", ["CONFIRMED", "INCORRECT", "PARTIALLY_CORRECT"])
                actual = st.text_input("Actual root cause (optional)")
                note = st.text_area("Note")
                if st.form_submit_button("Submit feedback", type="primary"):
                    if call(api.post, "/feedback", {"incident_id": incident_id, "feedback_status": verdict,
                                                    "actual_root_cause": actual or None, "human_note": note or None}):
                        st.success("Feedback recorded.")
        with right:
            if report["incident_state"] == "MANUAL_FIX_REQUIRED":
                st.caption("Fixed the cause? Use I applied the fix on the Solution tab.")
            with ui.card("review-close"):
                ui.section("Close manually", "inventory")
                close_note = st.text_input("Manual close note")
                if st.button("Close incident manually") and close_note:
                    if call(api.post, f"/incidents/{incident_id}/manual-close", {"note": close_note}):
                        st.success("Closed.")


def page_approvals(api: TriageApi) -> None:
    ui.page_header("Approvals Queue", "Plans waiting for an authenticated human decision.", "pending_actions")
    pending = call(api.get, "/approvals/pending") or []
    if not pending:
        with ui.card("no-approvals"):
            ui.empty("Nothing awaiting approval", "New plans appear here as soon as triage proposes them.", "task_alt")
        return
    for view in pending:
        plan = view["plan"]
        target = plan.get("target") or {}
        with ui.card(f"approval-{plan['remediation_id']}"):
            info, action = st.columns([4, 1], vertical_alignment="center")
            with info:
                st.markdown(f"<div class='tr-row-title' style='font-size:16px'>{html.escape(target.get('dag_id') or '')}"
                            f" · {html.escape(plan['action_type'])}</div>"
                            + ui.badge(plan["risk_level"], risk=True, label=f"{plan['risk_level']} risk")
                            + ui.badge(plan["recovery_scope"], tone_name="blue")
                            + ui.badge("expires", label=f"expires in {_expires_in(plan['expires_at'])}",
                                       tone_name="amber")
                            + ui.badge("may", label="you may approve" if view["caller_may_approve"]
                                       else "you cannot approve",
                                       tone_name="green" if view["caller_may_approve"] else "gray"),
                            unsafe_allow_html=True)
                ui.kv([("Run", target.get("dag_run_id") or "-"),
                       ("Tasks", ", ".join(t["task_id"] for t in plan["task_instances_to_clear"])),
                       ("Plan", f"{plan['remediation_id']} v{plan['plan_version']}")])
                st.progress(view["valid_approvals"] / max(view["approvals_required"], 1),
                            text=f"{view['valid_approvals']} of {view['approvals_required']} approval(s)")
            action.button("Review", key=f"open-{plan['remediation_id']}", type="primary", width="stretch",
                          on_click=go_to, args=("Incident Details", plan["incident_id"]))


def page_evidence(api: TriageApi) -> None:
    """Which question each evidence item answers and how far to trust it (GET /incidents/{id}/evidence-view).
    Evidence text and values are untrusted: they are shown only in tables, JSON viewers and plain text, never as
    Markdown or HTML (labels, captions and expander titles carry only code-written words and identifiers)."""
    ui.page_header("Evidence Explorer", "Which question each piece of evidence answers, how far to trust it, and what "
                   "could not be checked.", "manage_search")
    incident_id = _incident_picker(api)
    view = call(api.get, f"/incidents/{incident_id}/evidence-view") if incident_id else None
    if not view:
        return
    items = {i["evidence_id"]: i for i in view["items"]}
    with ui.card("evidence-header"):
        ui.kv([("Incident state", view["state"]),
               ("Supersedes", view.get("supersedes") or "none"),
               ("Superseded by", view.get("superseded_by") or "none"),
               ("Collected", f"{ui.short_time(view['collected_from'])} – {ui.short_time(view['collected_to'])} UTC"
                if view.get("collected_from") else "nothing collected"),
               ("Evidence items", len(items))])
        if view.get("note"):
            st.info(view["note"], icon=":material/history:")
    after = view.get("after_fix")
    if after:
        with ui.card("evidence-after"):
            ui.section("After the fix", "fact_check", "what the agent read when verifying")
            ui.kv([("Execution", after["execution_status"]), ("Verification", after["verification_status"]),
                   ("Depth", after["verification_depth"])])
            st.caption(after["caveat"])
            st.json(after["readings"], expanded=False)
    with ui.card("evidence-unchecked"):
        ui.section("What we couldn't check", "help", "capabilities not read, evidence missing or excluded, "
                   "integrity failures")
        if view["couldnt_check"]:
            st.dataframe([{"kind": c["kind"], "what": c["what"], "why": c["reason"]} for c in view["couldnt_check"]],
                         width="stretch", hide_index=True)
        else:
            ui.empty("Nothing left unchecked", "Every capability was read and every item counts.", "check_circle")

    def rows(ids: list[str]) -> list[dict[str, Any]]:
        return [{"read from": items[i]["read_from"], "what it says": items[i]["description"],
                 "trust": items[i]["reliability"], "labels": "; ".join(items[i]["labels"]),
                 "cited as support": "; ".join(c.removeprefix("cited as support: ")
                                               for c in items[i]["cited_as_support"]),
                 "flagged": "integrity" if items[i]["flagged"] else "",
                 "collected": ui.short_time(items[i]["collected_at"]), "id": i} for i in ids]

    with ui.card("evidence-questions"):
        ui.section("By question", "quiz", "an item can answer more than one")
        for group in view["groups"]:
            if group["evidence_ids"]:
                with st.expander(f"{group['question']} · {len(group['evidence_ids'])} item(s)"):
                    st.dataframe(rows(group["evidence_ids"]), width="stretch", hide_index=True)
        with st.expander(f"All evidence · {len(items)} item(s)"):
            st.dataframe(rows(list(items)), width="stretch", hide_index=True)
    with ui.card("evidence-inspect"):
        ui.section("Inspect an item", "search", "raw value as data; provenance below")
        picked = st.selectbox("Item", list(items), format_func=lambda i: f"{i} · {items[i]['category']}")
        item = items[picked]
        st.text(f"Read from: {item['read_from']}\nWhat it says: {item['description']}\n"
                f"Trust: {item['reliability']} · {item['temporal_label']} · integrity {item['integrity']}")
        for label in [*item["labels"], *item["cited_as_support"]]:
            st.text(f"• {label}")
        st.json({"value": item["value"]}, expanded=False)
        with st.expander("Provenance (adapter, capability, tool, source)"):
            st.json(item["provenance"])
    code_items = [i for i in items.values() if i.get("content_kind") == "DAG_CODE_EXCERPT"]
    if code_items:
        with ui.card("evidence-dag-code"):
            ui.section("DAG code", "code", "the failing line from the DAG file, as plain code")
            for code_item in code_items:
                st.text("\n".join(code_item["labels"]) or code_item["description"])
                if code_item.get("value"):
                    st.code(code_item["value"], language=None)


def page_audit(api: TriageApi) -> None:
    ui.page_header("Audit Log", "Append-only, hash-chained record of every decision and state change.", "receipt_long")
    with ui.card("audit-verify"):
        info, action = st.columns([4, 1], vertical_alignment="center")
        info.markdown("<div class='tr-row-title'>Chain integrity</div><div class='tr-row-meta'>Recomputes every hash "
                      "in the chain; any edited or deleted event breaks it.</div>", unsafe_allow_html=True)
        if action.button("Verify the whole chain", type="primary", width="stretch"):
            result = call(api.get, "/audit/verify")
            if result:
                (st.success if result["valid"] else st.error)(chain_result_text(result))
    incident_id = _incident_picker(api)
    events = (call(api.get, f"/incidents/{incident_id}/audit") or {}).get("events", []) if incident_id else []
    if not incident_id:
        return
    with ui.card("audit-events"):
        ui.section("Events", "list_alt", f"{len(events)} event(s)")
        rows = [{"seq": e["seq"], "time": ui.short_time(e["timestamp"]), "actor": e["actor"],
                 "event": e["event_type"], "hash": e["hash"][:12]} for e in events]
        st.dataframe(rows, width="stretch", hide_index=True)
        st.download_button("Download events (JSON)", json.dumps(events, indent=2), file_name=f"audit-{incident_id}.json",
                           icon=":material/download:")


def _open_incident(incident_id: str) -> None:
    go_to("Incident Details", incident_id)


def page_reports(api: TriageApi) -> None:
    ui.page_header("Reports", "One row per incident: what broke, what the agent decided and where it stands.",
                   "summarize")
    reports = call(api.get, "/reports") or []
    if not reports:
        with ui.card("no-reports"):
            ui.empty("No reports yet", "Reports appear after the first diagnosis. Connect your Airflow, then "
                     "diagnose a failed run from Failed Runs.", "summarize")
            next_step(api, "reports")
        return
    with ui.card("report-filters"):
        a, b, c = st.columns(3)
        pipelines = a.multiselect("Pipeline", sorted({r["pipeline_id"] for r in reports}))
        classes = b.multiselect("Remediation class", sorted({r["remediation_class"] for r in reports}))
        states = c.multiselect("State", sorted({r["incident_state"] for r in reports}))
        superseded = st.toggle("Show superseded incidents", value=False,
                               help="Incidents replaced by a later Diagnose again of the same failed run.")
    filtered = [r for r in reports if (not pipelines or r["pipeline_id"] in pipelines)
                and (not classes or r["remediation_class"] in classes) and (not states or r["incident_state"] in states)]
    rows = report_rows(filtered, include_superseded=superseded)
    with ui.card("report-table"):
        ui.section("Incidents", "table", f"{len(rows)} shown")
        st.markdown(html.escape(outcome_summary(rows)))
        if not rows:
            st.caption("No incident matches these filters.")
            return
        public = [{k: v for k, v in r.items() if not k.startswith("_")} for r in rows]
        st.dataframe([{**r, "time": ui.short_time(r["time"])} for r in public], width="stretch", hide_index=True)
        pick, go = st.columns([3, 1], vertical_alignment="bottom")
        by_id = {r["incident"]: r for r in public}
        chosen = pick.selectbox("Open an incident", list(by_id),
                                format_func=lambda i: f"{by_id[i]['pipeline']} · {by_id[i]['task']} · {i}")
        go.button("Open in Incident Details", icon=":material/open_in_new:", width="stretch", on_click=_open_incident,
                  args=(chosen,))
        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        d1, d2, d3 = st.columns(3)
        d1.download_button("Download CSV", reports_csv(rows), file_name="incidents.csv", mime="text/csv",
                           icon=":material/download:", width="stretch")
        d2.download_button("Download Markdown", reports_markdown(rows, generated_at=stamp), file_name="incidents.md",
                           mime="text/markdown", icon=":material/download:", width="stretch")
        d3.download_button("Download JSON", json.dumps(filtered, indent=2), file_name="reports.json",
                           mime="application/json", icon=":material/download:", width="stretch")


def _pct(value: Any) -> str:
    return "-" if value is None else f"{value:.0%}"


def page_quality(api: TriageApi) -> None:
    """Diagnosis Quality (SPEC Part P): accuracy on this deployment's own incidents, from engineer feedback only. The
    offline evaluation is a maintainer's release check (SPEC Part S) and is not shown here."""
    ui.page_header("Diagnosis Quality", "How often the agent's diagnoses were right on your own incidents, as "
                   "reviewed by your engineers.", "rate_review")
    data = call(api.get, "/evaluation/feedback")
    if data is None:
        return
    with ui.card("quality"):
        ui.section("Reviewed diagnoses", "rate_review",
                   f"{data['labelled']} of {data['incidents']} incident(s) reviewed by an engineer")
        if not data["labelled"]:
            ui.empty("No engineer feedback yet",
                     "Open an incident, go to Review & actions and mark the diagnosis CONFIRMED, PARTIALLY_CORRECT or "
                     "INCORRECT. Accuracy is then measured here, separately for MOCK and LIVE LLM runs.", "rate_review")
            return
        for mode in data["modes"]:
            if not mode["labelled"]:
                continue
            st.markdown(ui.badge(mode["llm_mode"], label=f"LLM {mode['llm_mode']}",
                                 tone_name="gray" if mode["llm_mode"] == "MOCK" else "blue"), unsafe_allow_html=True)
            cols = st.columns(4)
            cols[0].metric("Diagnosis confirmed", _pct(mode["accuracy"]))
            cols[1].metric("Confirmed or partly right", _pct(mode["accuracy_incl_partial"]))
            cols[2].metric("Overconfidence (HIGH but wrong)", _pct(mode["overconfidence_rate"]))
            cols[3].metric("Review coverage", _pct(mode["coverage"]))
            st.dataframe([{"category": k, "reviewed": v["labelled"], "confirmed": v["confirmed"],
                           "partly": v["partially_correct"], "incorrect": v["incorrect"],
                           "accuracy": _pct(v["accuracy"])} for k, v in mode["by_category"].items()],
                         width="stretch", hide_index=True)
        st.caption(data["caveat"] + " Export the reviewed set with: python -m api.cli export-labelled --out "
                   "labelled.jsonl")


def _change_password(current: str, new: str, repeat: str) -> None:
    if not current or not new:
        st.error("Enter your current and new password.")
        return
    if new != repeat:
        st.error("The new passwords do not match.")
        return
    try:
        client().post("/auth/password", {"current_password": current, "new_password": new})
    except ApiError as exc:
        st.error({401: "Your current password is incorrect.",
                  429: "Too many failed attempts. Wait a few minutes and try again."}.get(exc.status, exc.detail))
        return
    except Exception as exc:
        st.error(unreachable_text(exc))
        return
    sign_out_locally("Password changed. Sign in with your new password.")
    st.rerun()


LIMIT_HELP = {"MAX_HEALING_CYCLES": "Healing executions per incident before escalating",
              "APPROVAL_TTL_MINUTES": "Approval validity, checked again at execution time",
              "HIGH_RISK_APPROVALS": "Distinct approvers required for HIGH-risk plans",
              "MAX_TASKS_CLEARED": "Largest task list a single plan may clear",
              "MAX_ACTIONS_PER_DAG_PER_HOUR": "Rate limit per DAG"}


def page_settings(api: TriageApi) -> None:
    ui.page_header("Settings", "Kill switches, execution mode, limits and the emergency halt.", "settings")
    settings = call(api.get, "/settings")
    if not settings:
        return
    kill = settings["kill_switches"]
    left, right = st.columns([2, 3], gap="medium")
    with left, ui.card("settings-mode"):
        ui.section("Execution & safety", "shield")
        ui.kv([("Execution mode", ui.badge(settings["execution_mode"], tone_name="red" if settings["execution_mode"] == "LIVE" else "blue")),
               ("HEALING_ENABLED", ui.badge(str(kill["HEALING_ENABLED"]), tone_name="green" if kill["HEALING_ENABLED"] else "gray")),
               ("Halted", ui.badge(str(kill["halted"]), tone_name="red" if kill["halted"] else "green")),
               ("Auth provider", ui.badge(settings["auth_provider"], label=f"{settings['auth_provider']} · "
                                          f"{'ok' if settings['auth_provider_ok'] else 'UNAVAILABLE'}",
                                          tone_name="green" if settings["auth_provider_ok"] else "red")),
               ("Demo mode", ui.badge(str(settings["demo_mode"]), tone_name="amber" if settings["demo_mode"] else "gray"))])
        st.caption(settings["verification"]["caveat"])
    with right, ui.card("settings-limits"):
        ui.section("Limits", "speed")
        st.dataframe([{"setting": k, "value": v, "meaning": LIMIT_HELP.get(k, "")}
                      for k, v in settings["limits"].items()], width="stretch", hide_index=True)
        st.caption(f"Verification polls every {settings['verification']['VERIFY_POLL_SECONDS']} s for up to "
                   f"{settings['verification']['VERIFY_TIMEOUT_SECONDS']} s.")
    if st.session_state.get("health", {}).get("banners", {}).get("auth_provider") == "token":
        with ui.card("settings-password"):
            ui.section("Change your password", "password", "signs you out everywhere")
            with st.form("change-password", border=False, clear_on_submit=True):
                current = st.text_input("Current password", type="password")
                new = st.text_input("New password (at least 12 characters)", type="password")
                repeat = st.text_input("Repeat new password", type="password")
                if st.form_submit_button("Change password", type="primary"):
                    _change_password(current, new, repeat)
    if not is_human_admin(api):
        return
    with ui.card("halt", danger=True):
        ui.section("Danger zone: halt all healing", "emergency_home", "ADMIN only")
        st.caption("Immediately blocks every pending plan. Nothing already dispatched is undone.")
        reason_col, button_col = st.columns([3, 1], vertical_alignment="bottom")
        reason = reason_col.text_input("Halt reason", placeholder="Why are you halting healing?")
        if button_col.button("HALT ALL HEALING (ADMIN)", type="primary", width="stretch") and reason:
            result = call(api.post, "/admin/healing/halt", {"reason": reason})
            if result:
                st.error(f"Healing halted; blocked plans: {result['blocked_plans']}")


def page_limits(api: TriageApi) -> None:
    ui.page_header("Limits", "Every limit, timeout and lifetime in effect, and what happens beyond it.", "speed")
    data = call(api.get, "/limits")
    if not data:
        return
    with ui.card("limits"):
        st.dataframe([{"limit": r["label"], "value": r["value"], "what it limits": r["limits"],
                       "beyond it": r["beyond"], "counted in": r["counted_in"]} for r in data["limits"]],
                     width="stretch", hide_index=True)
        st.caption(data["note"])


ROLE_CHOICES = ["VIEWER", "ENGINEER", "APPROVER", "ADMIN"]


def _show_one_time(principal_id: str, one_time: str) -> None:
    """The one-time password, in this render only: it is never kept in the session or shown again."""
    st.success(f"One-time password for {principal_id}. It is shown now and never again: give it to the person "
               "directly. They must change it when they first sign in.")
    st.code(one_time, language=None)


def page_users(api: TriageApi) -> None:
    ui.page_header("Users", "Who can sign in, with which roles. HUMAN ADMIN only.", "group")
    try:
        listing = api.get("/principals")
    except ApiError as exc:
        if exc.status == 404:
            st.info("Users are managed here only with token sign-in (AUTH_PROVIDER=token). DEMO MODE has fixed "
                    "demo principals.")
        elif exc.status == 403:
            st.info("Only a HUMAN ADMIN manages users. Ask your administrator.")
        else:
            st.error(exc.describe(API_URL))
        return
    except Exception as exc:
        st.error(unreachable_text(exc))
        return
    with ui.card("users-create"):
        ui.section("Add a person", "person_add", "gets a one-time password")
        with st.form("create-user", border=False, clear_on_submit=True):
            new_id = st.text_input("Username", placeholder="e.g. priya.sharma")
            roles = st.multiselect("Roles", ROLE_CHOICES)
            if st.form_submit_button("Create", type="primary") and new_id and roles:
                created = call(api.post, "/principals", {"principal_id": new_id.strip(), "roles": roles})
                if created:
                    _show_one_time(created["principal_id"], created["one_time_password"])
                    listing = call(api.get, "/principals") or listing  # the list below shows the new person
    rows = listing["principals"]
    with ui.card("users-list"):
        ui.section("People", "group", f"{len(rows)} in total; none is ever deleted")
        st.dataframe([{"person": r["principal_id"], "type": r["principal_type"], "roles": ", ".join(r["roles"]),
                       "enabled": r["enabled"], "created by": r["created_by"],
                       "roles given by": ", ".join(f"{k}: {v}" for k, v in r["role_granted_by"].items())}
                      for r in rows], width="stretch", hide_index=True)
        st.caption("Automation accounts (SERVICE, with API tokens) are created only by the operator with the CLI.")
    if not rows:
        return
    with ui.card("users-change"):
        ui.section("Change a person", "manage_accounts", "every change is audited")
        target = st.selectbox("Person", [r["principal_id"] for r in rows], key="users_target")
        row = next(r for r in rows if r["principal_id"] == target)
        me = (st.session_state.get("me") or {}).get("principal_id")
        if target == me:
            st.caption("You cannot change your own roles or disable yourself: another ADMIN must do it.")
        new_roles = st.multiselect("Roles", ROLE_CHOICES, default=row["roles"], key=f"roles_{target}")
        save, toggle, reset = st.columns(3)
        if save.button("Save roles", disabled=target == me or not new_roles, width="stretch"):
            if call(api.put, f"/principals/{target}/roles", {"roles": new_roles}):
                st.success(f"Roles saved for {target}.")
        action = "disable" if row["enabled"] else "enable"
        if toggle.button(action.capitalize(), disabled=target == me, width="stretch"):
            done = call(api.post, f"/principals/{target}/{action}", {})
            if done:
                st.success(done["note"])
        if row["principal_type"] == "HUMAN" and reset.button("Reset password", width="stretch"):
            done = call(api.post, f"/principals/{target}/reset-password", {})
            if done:
                _show_one_time(target, done["one_time_password"])


def page_first_password() -> None:
    """After signing in with a one-time password, nothing else is allowed until it is changed (SPEC Part O)."""
    ui.page_header("Choose your password", "You signed in with a one-time password. Choose your own to continue.",
                   "password")
    with ui.card("first-password"):
        with st.form("first-password-form", border=False, clear_on_submit=True):
            current = st.text_input("One-time password", type="password")
            new = st.text_input("New password (at least 12 characters)", type="password")
            repeat = st.text_input("Repeat new password", type="password")
            if st.form_submit_button("Set my password", type="primary"):
                _change_password(current, new, repeat)
    if st.button("Sign out", icon=":material/logout:"):
        sign_out_locally("You have signed out.")
        st.rerun()


RENDERERS = {"Overview": page_overview, "Connect a platform": page_connect, "Failed Runs": page_failed_runs,
             "Pipelines": page_pipelines, "Register Pipeline": page_register,
             "Run Triage": page_run_triage, "Incident Details": page_incident, "Approvals Queue": page_approvals,
             "Evidence Explorer": page_evidence, "Audit Log": page_audit, "Reports": page_reports,
             "Diagnosis Quality": page_quality, "Settings": page_settings, "Users": page_users,
             "Limits": page_limits}


def main() -> None:
    line = startup_line(os.environ.get("TRUSTED_PROXIES", ""), os.environ.get("TRUSTED_UI_SERVERS", ""))
    if line:  # SPEC Part M: once per UI process
        _ui_log.warning(line)
    st.set_page_config(page_title=APP_TITLE, layout="wide",
                       page_icon=str(LOGO_FILES[0]) if LOGO_FILES[0].is_file() else ":material/troubleshoot:")
    try:
        health = TriageApi(API_URL).health()
    except Exception as exc:
        st.error(unreachable_text(exc))
        return
    st.session_state["health"] = health
    if stale := version_warning(health, API_URL):
        st.warning(stale, icon=":material/update:")
    if health.get("banners", {}).get("auth_provider") != "demo" and not st.session_state.get("token"):
        page_login(health)
        return
    ui.inject_css()
    if st.session_state.get("must_change_password"):
        page_first_password()
        return
    page = sidebar(health)
    banners(health)
    if note := st.session_state.pop("page_note", None):
        st.info(note, icon=":material/lock:")
    # On a page switch the page area is first replaced by an empty slot, which drops the previous page's cards at once;
    # otherwise Streamlit leaves them on screen, faded, under the new page until it finishes loading. Reruns of the
    # same page keep their elements in place, so forms and the tracker do not flicker.
    area = st.empty() if st.session_state.get("drawn_page") != page else st
    st.session_state["drawn_page"] = page
    with area.container():
        RENDERERS[page](client())


main()

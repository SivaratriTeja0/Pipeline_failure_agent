"""Small design kit for the Streamlit UI: page headers, KPI cards, status badges, content cards and empty
states, all in the brand palette. Presentation only: nothing here talks to the API or decides anything."""

import html
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import streamlit as st
from status_view import state_label

ORANGE = "#F15A22"


class Html(str):
    """Trusted markup built by this kit (badges). Everything else is escaped before rendering."""

# Tone of a status value wherever it is shown (badges, table dots). Unknown values fall back to "gray".
TONES: dict[str, str] = {
    # incident states
    "RESOLVED": "green", "NO_ACTION_REQUIRED": "green", "AWAITING_APPROVAL": "orange", "APPROVED": "blue",
    "EXECUTING": "blue", "VERIFYING": "blue", "POLICY_VALIDATING": "blue", "REVALIDATING": "blue",
    "INVESTIGATING": "blue", "RE_INVESTIGATING": "blue", "DIAGNOSED": "blue", "PLAN_PROPOSED": "blue",
    "DETECTED": "blue", "MANUAL_FIX_REQUIRED": "amber", "AWAITING_FIX_CONFIRMATION": "amber",
    "AWAITING_CAUSE_CLEARED": "amber",
    "ESCALATED": "red", "BLOCKED": "red", "EXECUTION_UNCERTAIN": "red", "RECONCILING": "amber",
    "REJECTED": "gray", "EXPIRED": "gray", "CANCELLED": "gray",
    # remediation classes
    "AUTOMATABLE": "orange",
    # confidence / risk
    "HIGH": "green", "MEDIUM": "amber", "LOW": "red",
    # rerun safety
    "SAFE": "green", "SAFE_WITH_CONDITIONS": "amber", "UNKNOWN": "gray", "UNSAFE": "red",
    # plan / execution / verification
    "PENDING": "orange", "NOT_EXECUTED": "gray", "QUEUED": "blue", "RUNNING": "blue", "SUCCESS": "green",
    "FAILED": "red", "UNCERTAIN": "red", "VERIFIED": "green", "RECOVERY_FAILED": "red", "INCONCLUSIVE": "amber",
    "NOT_VERIFIED": "gray", "COMPLETE": "green", "INCOMPLETE_UNGROUNDED": "amber", "INSUFFICIENT_EVIDENCE": "amber",
    "CURRENT": "green", "HISTORICAL": "gray", "STALE": "amber", "MISMATCHED": "red",
    # capabilities
    "AVAILABLE": "green", "UNAVAILABLE": "gray", "NOT_APPLICABLE": "gray",
    # guided fix: solution card fix types and re-check verdicts
    "AUTO_RETRY": "orange", "GUIDED_MANUAL": "amber", "NO_ACTION": "green",
    "CONFIRMED": "green", "REFUTED": "red", "UNCONFIRMED": "amber",
    "CLEARED": "green", "STILL_WAITING": "amber", "ENDED": "gray",
}
RISK_TONES = {"LOW": "green", "MEDIUM": "amber", "HIGH": "red"}  # risk reads the other way round from confidence
DOTS = {"green": "🟢", "amber": "🟡", "orange": "🟠", "red": "🔴", "blue": "🔵", "gray": "⚪"}

KIT_CSS = """<style>
[data-testid="stAppViewContainer"]{background:#f6f7fb}
[data-testid="stHeader"]{background:transparent}
[data-testid="stMainBlockContainer"]{max-width:1400px;padding-top:2.2rem}
h1,h2,h3{color:#1d2340}
/* page header */
.tr-head{display:flex;align-items:center;gap:14px;margin:0 0 6px}
.tr-head-icon{flex:0 0 46px;height:46px;border-radius:12px;display:flex;align-items:center;justify-content:center;
  background:linear-gradient(135deg,#ff8a4c,#F15A22);color:#fff;font-family:"Material Symbols Rounded";font-size:26px;
  box-shadow:0 6px 14px rgba(241,90,34,.25)}
.tr-head h1{font-size:26px;font-weight:800;margin:0;padding:0;line-height:1.2}
.tr-head p{margin:2px 0 0;color:#6b7185;font-size:14px}
.tr-section{font-size:15px;font-weight:700;color:#1d2340;margin:4px 0 8px;display:flex;align-items:center;gap:8px}
.tr-section i{font-style:normal;font-family:"Material Symbols Rounded";color:#F15A22;font-size:20px}
.tr-section small{font-weight:500;color:#8a8fa0;font-size:12px}
/* content cards: any container keyed "card-..." */
[class*="st-key-card-"]{background:#fff;border:1px solid #eaecf2;border-radius:14px;padding:18px 20px 14px;
  box-shadow:0 1px 3px rgba(16,24,40,.05)}
[class*="st-key-card-danger"]{border-color:#f3c3bd;background:#fffafa}
/* metrics as cards */
[data-testid="stMetric"]{background:#fff;border:1px solid #eaecf2;border-radius:14px;padding:14px 16px;
  box-shadow:0 1px 3px rgba(16,24,40,.05)}
[data-testid="stMetricLabel"] p{color:#6b7185;font-size:13px;font-weight:600}
[data-testid="stMetricValue"]{font-size:26px;font-weight:800;color:#1d2340}
/* KPI cards (HTML) */
.tr-kpis{display:grid;grid-template-columns:repeat(var(--n,4),minmax(0,1fr));gap:12px;margin:2px 0 6px}
@media (max-width: 1200px){.tr-kpis{grid-template-columns:repeat(auto-fit,minmax(170px,1fr))}}
.tr-kpi{background:#fff;border:1px solid #eaecf2;border-radius:14px;padding:14px 16px;display:flex;gap:12px;
  align-items:center;box-shadow:0 1px 3px rgba(16,24,40,.05)}
.tr-kpi-icon{flex:0 0 40px;height:40px;border-radius:10px;display:flex;align-items:center;justify-content:center;
  font-family:"Material Symbols Rounded";font-size:22px}
.tr-kpi-label{font-size:12.5px;color:#6b7185;font-weight:600}
.tr-kpi-value{font-size:24px;font-weight:800;color:#1d2340;line-height:1.15}
.tr-kpi-sub{font-size:11.5px;color:#8a8fa0}
/* badges */
.tr-badge{display:inline-flex;align-items:center;gap:5px;padding:2px 9px;border-radius:999px;font-size:12px;
  font-weight:600;white-space:nowrap;border:1px solid transparent;margin:0 4px 4px 0;line-height:18px}
.tr-badge::before{content:"";width:6px;height:6px;border-radius:50%;background:currentColor;opacity:.85}
.tone-green{background:#eaf7ef;color:#1e7a45;border-color:#c6e9d3}
.tone-amber{background:#fff6e5;color:#9a6200;border-color:#f6dfaa}
.tone-orange{background:#fff1ea;color:#c9461a;border-color:#f8cdb8}
.tone-red{background:#fdecec;color:#b42318;border-color:#f6c6c1}
.tone-blue{background:#eaf1fd;color:#1f4fb4;border-color:#c8d9f7}
.tone-gray{background:#f1f2f5;color:#4b5163;border-color:#e0e2e8}
.tr-kv{display:grid;grid-template-columns:max-content 1fr;gap:6px 16px;font-size:14px;margin:4px 0}
.tr-kv dt{color:#6b7185;font-weight:600}.tr-kv dd{margin:0;color:#1d2340;word-break:break-word}
/* attention rows */
.tr-row{display:flex;align-items:flex-start;gap:12px}
.tr-row-icon{flex:0 0 36px;height:36px;border-radius:10px;display:flex;align-items:center;justify-content:center;
  font-family:"Material Symbols Rounded";font-size:20px}
.tr-row-title{font-weight:700;color:#1d2340;font-size:14.5px}
.tr-row-meta{color:#6b7185;font-size:13px;margin-top:2px}
/* empty state */
.tr-empty{text-align:center;padding:26px 10px;color:#6b7185}
.tr-empty i{font-style:normal;font-family:"Material Symbols Rounded";font-size:40px;color:#f3a37f;display:block}
.tr-empty b{display:block;color:#1d2340;font-size:15px;margin:6px 0 2px}
/* timeline */
.tr-timeline{list-style:none;margin:4px 0 0;padding:0 0 0 14px;border-left:2px solid #f1d3c4}
.tr-timeline li{position:relative;margin:0 0 10px 0;padding-left:10px;font-size:13px;color:#3c4257}
.tr-timeline li::before{content:"";position:absolute;left:-21px;top:5px;width:10px;height:10px;border-radius:50%;
  background:#fff;border:2px solid #F15A22}
.tr-timeline b{color:#1d2340}.tr-timeline span{color:#8a8fa0;font-size:12px}
/* tables, tabs, expanders, buttons */
[data-testid="stDataFrame"]{border-radius:10px;overflow:hidden}
[data-baseweb="tab-list"]{gap:4px;border-bottom:1px solid #eaecf2}
[data-baseweb="tab"]{padding:8px 14px;font-weight:600}
[data-testid="stExpander"] details{background:#fff;border:1px solid #eaecf2;border-radius:12px}
.stButton button,[data-testid="stFormSubmitButton"] button,[data-testid="stDownloadButton"] button{border-radius:10px;
  font-weight:600}
[data-testid="stProgress"] > div > div > div > div{background-color:#F15A22}
/* guided fix: progress stepper + outcome callout */
.tr-steps{display:flex;gap:0;margin:6px 0 4px;flex-wrap:wrap}
.tr-step{flex:1 1 120px;min-width:110px;position:relative;padding:0 6px 0 0;text-align:center}
.tr-step::before{content:"";position:absolute;top:15px;left:calc(-50% + 18px);right:calc(50% + 18px);height:3px;
  background:#e6e8ef}
.tr-step:first-child::before{display:none}
.tr-step .n{width:32px;height:32px;margin:0 auto 6px;border-radius:50%;display:flex;align-items:center;
  justify-content:center;font-weight:700;font-size:14px;background:#f2f3f7;color:#8a8fa0;border:2px solid #e6e8ef;
  position:relative;z-index:1}
.tr-step .l{font-size:12.5px;font-weight:600;color:#5b6070}.tr-step .t{font-size:11px;color:#9aa0b0}
.tr-step.done .n{background:#16a34a;border-color:#16a34a;color:#fff}.tr-step.done::before{background:#16a34a}
.tr-step.current .n{background:#fff;border-color:#F15A22;color:#F15A22;box-shadow:0 0 0 4px rgba(241,90,34,.15)}
.tr-step.current .l{color:#F15A22}
.tr-step.failed .n{background:#dc2626;border-color:#dc2626;color:#fff}.tr-step.failed .l{color:#dc2626}
.tr-step.skipped .n{background:#fff;border-style:dashed}
.tr-outcome{border-radius:12px;padding:12px 14px;margin-top:10px;border:1px solid}
.tr-outcome b{display:block;font-size:14.5px;margin-bottom:2px}.tr-outcome p{margin:2px 0;font-size:13px}
.tr-outcome.ok{background:#f0fdf4;border-color:#bbf7d0;color:#14532d}
.tr-outcome.info{background:#eff6ff;border-color:#bfdbfe;color:#1e3a8a}
.tr-outcome.warn{background:#fffbeb;border-color:#fde68a;color:#78350f}
.tr-outcome.bad{background:#fef2f2;border-color:#fecaca;color:#7f1d1d}
.tr-cite{display:inline-block;font-size:11px;color:#8a8fa0;margin-left:4px}
</style>"""


def inject_css() -> None:
    st.markdown(KIT_CSS, unsafe_allow_html=True)


def tone(value: Any, *, risk: bool = False) -> str:
    key = str(value)
    return (RISK_TONES if risk else TONES).get(key, "gray")


def badge(value: Any, *, label: str | None = None, risk: bool = False, tone_name: str | None = None) -> Html:
    text = label if label is not None else str(value).replace("_", " ")
    return Html(f'<span class="tr-badge tone-{tone_name or tone(value, risk=risk)}">{html.escape(text)}</span>')


def state_badge(state: Any, dry_run_complete: Any = False) -> Html:
    """An incident state; a finished DRY_RUN (sole reason it ended) reads neutral, with the real state kept."""
    text, tone_name = state_label(str(state), dry_run_complete)
    return badge(state, label=text.replace("_", " "), tone_name=tone_name or None)


def state_dot(state: Any, dry_run_complete: Any = False) -> str:
    if state in (None, ""):
        return ""
    text, tone_name = state_label(str(state), dry_run_complete)
    return f"{DOTS[tone_name or tone(state)]} {text.replace('_', ' ')}"


def dot(value: Any, *, risk: bool = False) -> str:
    """A status rendered for tables (data frames cannot hold HTML): coloured dot + text."""
    if value in (None, ""):
        return ""
    return f"{DOTS[tone(value, risk=risk)]} {str(value).replace('_', ' ')}"


def page_header(title: str, subtitle: str, icon: str) -> None:
    st.markdown(f'<div class="tr-head"><div class="tr-head-icon">{icon}</div><div><h1>{html.escape(title)}</h1>'
                f'<p>{html.escape(subtitle)}</p></div></div>', unsafe_allow_html=True)


def section(title: str, icon: str = "", note: str = "") -> None:
    st.markdown(f'<div class="tr-section">{f"<i>{icon}</i>" if icon else ""}{html.escape(title)}'
                f'{f" <small>{html.escape(note)}</small>" if note else ""}</div>', unsafe_allow_html=True)


@contextmanager
def card(key: str, *, danger: bool = False) -> Iterator[Any]:
    """A white content card. Keys must be unique per page run."""
    container = st.container(key=f"card-{'danger-' if danger else ''}{key}")
    with container:
        yield container


_KPI_TONES = {"orange": ("#fff1ea", ORANGE), "green": ("#eaf7ef", "#1e7a45"), "red": ("#fdecec", "#b42318"),
              "amber": ("#fff6e5", "#9a6200"), "blue": ("#eaf1fd", "#1f4fb4"), "gray": ("#f1f2f5", "#4b5163")}


def kpis(items: list[tuple[str, Any, str, str, str]]) -> None:
    """KPI cards: (label, value, icon, tone, sub-text)."""
    cells = []
    for label, value, icon, tone_name, sub in items:
        bg, fg = _KPI_TONES.get(tone_name, _KPI_TONES["gray"])
        cells.append(f'<div class="tr-kpi"><div class="tr-kpi-icon" style="background:{bg};color:{fg}">{icon}</div>'
                     f'<div><div class="tr-kpi-label">{html.escape(label)}</div>'
                     f'<div class="tr-kpi-value">{html.escape(str(value))}</div>'
                     f'<div class="tr-kpi-sub">{html.escape(sub)}</div></div></div>')
    st.markdown(f'<div class="tr-kpis" style="--n:{len(items)}">{"".join(cells)}</div>', unsafe_allow_html=True)


def kv(rows: list[tuple[str, Any]]) -> None:
    """A compact key/value list. Values are escaped unless they are kit-built ``Html`` (badges)."""
    body = "".join(f"<dt>{html.escape(k)}</dt><dd>{v if isinstance(v, Html) else html.escape(str(v))}</dd>"
                   for k, v in rows)
    st.markdown(f'<dl class="tr-kv">{body}</dl>', unsafe_allow_html=True)


def empty(title: str, text: str, icon: str = "inbox") -> None:
    st.markdown(f'<div class="tr-empty"><i>{icon}</i><b>{html.escape(title)}</b>{html.escape(text)}</div>',
                unsafe_allow_html=True)


def attention_row(icon: str, tone_name: str, title: str, meta_html: str) -> None:
    bg, fg = _KPI_TONES.get(tone_name, _KPI_TONES["gray"])
    st.markdown(f'<div class="tr-row"><div class="tr-row-icon" style="background:{bg};color:{fg}">{icon}</div>'
                f'<div><div class="tr-row-title">{html.escape(title)}</div><div class="tr-row-meta">{meta_html}</div>'
                '</div></div>', unsafe_allow_html=True)


def timeline(events: list[tuple[str, str, str]]) -> None:
    """(title, actor, time) items, oldest first."""
    if not events:
        st.caption("No events yet.")
        return
    items = "".join(f"<li><b>{html.escape(t)}</b> · {html.escape(actor)}<br><span>{html.escape(when)}</span></li>"
                    for t, actor, when in events)
    st.markdown(f'<ul class="tr-timeline">{items}</ul>', unsafe_allow_html=True)


def short_time(value: str | None) -> str:
    return (value or "")[:19].replace("T", " ")


_STEP_MARK = {"done": "✓", "failed": "!", "skipped": "–"}


def stepper(stages: list[dict[str, Any]]) -> None:
    """Progress tracker stages: [{label, status, at}] with status done/current/pending/skipped/failed."""
    items = []
    for n, stage in enumerate(stages, start=1):
        status = stage.get("status", "pending")
        mark = _STEP_MARK.get(status, str(n))
        when = short_time(stage.get("at"))[11:16] if stage.get("at") else ""
        items.append(f'<div class="tr-step {html.escape(status)}"><div class="n">{mark}</div>'
                     f'<div class="l">{html.escape(stage.get("label", ""))}</div>'
                     f'<div class="t">{html.escape(when)}</div>'
                     f'<div class="t">{html.escape(stage.get("detail") or "")}</div></div>')
    st.markdown(f'<div class="tr-steps">{"".join(items)}</div>', unsafe_allow_html=True)


def outcome(title: str, happened: str, next_step: str, tone_name: str = "info") -> None:
    """A plain-language 'what happened / what you can do' callout (ok, info, warn, bad)."""
    tone_class = tone_name if tone_name in ("ok", "info", "warn", "bad") else "info"
    st.markdown(f'<div class="tr-outcome {tone_class}"><b>{html.escape(title)}</b><p>{html.escape(happened)}</p>'
                f'<p><b style="display:inline">Next:</b> {html.escape(next_step)}</p></div>', unsafe_allow_html=True)


def cites(evidence_ids: list[str]) -> Html:
    return Html(f'<span class="tr-cite">evidence: {html.escape(", ".join(evidence_ids))}</span>')

"""Links into the person's own Airflow web UI for a Solution card (Phase 2.4).

Built by code from the incident's own identifiers, never from LLM text. Each identifier must match its strict
pattern and is percent-encoded; a link whose identifier fails is left out. The agent never opens these links: they
are for the person, who signs in to Airflow with their own account and sees only what that account may see. No
credential is ever part of a link.

Page addresses differ by Airflow version: Airflow 2 (REST API v1) uses the grid view with query parameters,
Airflow 3 (REST API v2) uses path routes.
"""

from urllib.parse import quote

from core.models.base import PIPELINE_ID_RE, RUN_ID_RE, TASK_ID_RE
from core.models.guided import FixType, PlatformLink

# Problems fixed on an Airflow admin page, by normalized signal (SPEC Part E) or failure category.
_CONNECTION_SIGNALS = frozenset({"UNDEFINED_CONNECTION", "TLS_FAILURE", "AUTHORIZATION_FAILURE"})
_VARIABLE_SIGNALS = frozenset({"MISSING_VARIABLE"})
_CODE_FIX_TYPES = frozenset({FixType.GUIDED_MANUAL, FixType.UNKNOWN})


def _q(value: str) -> str:
    return quote(value, safe="")


def airflow_ui_links(web_url: str, api_version: str, *, fix_type: FixType, signals: set[str], category: str,
                     dag_id: str, dag_run_id: str, task_id: str | None, map_index: int | None = None
                     ) -> list[PlatformLink]:
    """The pages that help with this incident. ``web_url`` must already be validated (security.url_safety)."""
    if api_version not in ("v1", "v2") or not PIPELINE_ID_RE.match(dag_id):
        return []
    base = web_url.rstrip("/")
    dag = f"{base}/dags/{_q(dag_id)}"
    run_ok = bool(RUN_ID_RE.match(dag_run_id))
    mapped = map_index is not None and map_index >= 0
    v1 = api_version == "v1"
    links: list[PlatformLink] = []

    if run_ok and task_id is not None and TASK_ID_RE.match(task_id):
        if v1:
            url = (f"{dag}/grid?dag_run_id={_q(dag_run_id)}&task_id={_q(task_id)}"
                   + (f"&map_index={int(map_index)}" if mapped else "") + "&tab=logs")
        else:
            url = (f"{dag}/runs/{_q(dag_run_id)}/tasks/{_q(task_id)}"
                   + (f"/mapped/{int(map_index)}" if mapped else ""))
        links.append(PlatformLink(key="task_log", label="Failed task log", url=url,
                                  why="the full log of the failed task, every attempt"))
    if run_ok:
        url = f"{dag}/grid?dag_run_id={_q(dag_run_id)}" if v1 else f"{dag}/runs/{_q(dag_run_id)}"
        links.append(PlatformLink(key="dag_run", label="DAG run", url=url,
                                  why="every task of this run and its state"))
    if fix_type in _CODE_FIX_TYPES:
        links.append(PlatformLink(key="dag_code", label="DAG code", url=f"{dag}/code",
                                  why="the DAG file as Airflow loaded it (read-only there)"))
    # Airflow 2 only. Airflow 3's admin pages share their paths with the REST endpoints that set Connections and
    # Variables, which the forbidden-operations tripwire (SPEC L2) keeps out of the codebase, so they are not linked.
    if v1 and (signals & _CONNECTION_SIGNALS or category == "SECURITY_AUTHORIZATION"):
        links.append(PlatformLink(key="connections", label="Airflow Connections", url=f"{base}/connection/list/",
                                  why="where the connection is defined; change it there with your own account"))
    if v1 and signals & _VARIABLE_SIGNALS:
        links.append(PlatformLink(key="variables", label="Airflow Variables", url=f"{base}/variable/list/",
                                  why="where the Variable is defined; add or fix it there with your own account"))
    return links

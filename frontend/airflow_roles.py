"""Which Airflow role each account needs (SPEC Part P, Connect a platform). Fixed texts, in the same words as the
README's "Airflow least-privilege roles" (a test checks that the README contains each one)."""

READ_ROLE = "Read account: give it the Airflow role Viewer, which is read-only."

WRITE_ROLE = {
    "v1": ("Write account on Airflow 2: a dedicated clear role (for example TriageClear) with can_edit on DAGs, DAG "
           "Runs and Task Instances, and can_read on DAGs, DAG Runs, Task Instances and Task Logs. Never Admin."),
    "v2": ("Write account on Airflow 3 with the SimpleAuthManager: the role user (viewer cannot clear). Never "
           "admin."),
}

WRITE_WARNING = ("This role allows more than clearing: on Airflow 2.10.5 it can also pause DAGs and mark task or run "
                 "states; on Airflow 3.3.2 the user role can also trigger runs and delete DAG runs. The agent sends "
                 "only clearTaskInstances, but anyone holding these credentials could do more. Scope the role to the "
                 "onboarded DAGs and give this account to no one else.")


def write_role(api_version: str | None) -> str:
    """The write role text for a connection's REST API version (v1: Airflow 2, v2: Airflow 3); both when unknown."""
    return WRITE_ROLE.get(api_version or "", " ".join(WRITE_ROLE.values()))

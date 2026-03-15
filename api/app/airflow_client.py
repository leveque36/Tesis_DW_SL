import requests
from requests.auth import HTTPBasicAuth

from api.app.settings import settings


def trigger_dag(dag_id: str, conf: dict) -> dict:
    """
    Dispara un DAG por REST API v1 usando Basic Auth.
    Devuelve dict con ok/status/url/raw (+json si fue OK).
    """
    url = f"{settings.airflow_base_url.rstrip('/')}/api/v1/dags/{dag_id}/dagRuns"
    payload = {"conf": conf}

    auth = None
    if getattr(settings, "airflow_user", None) and getattr(settings, "airflow_password", None):
        auth = HTTPBasicAuth(settings.airflow_user, settings.airflow_password)

    try:
        r = requests.post(url, json=payload, auth=auth, timeout=30)
    except Exception as e:
        return {
            "ok": False,
            "status": 0,
            "url": url,
            "raw": f"request_error: {type(e).__name__}: {e}",
        }

    if r.status_code >= 400:
        return {
            "ok": False,
            "status": r.status_code,
            "url": url,
            "raw": r.text,
        }

    try:
        data = r.json()
    except Exception:
        data = {"raw": r.text}

    data.update({
        "ok": True,
        "status": r.status_code,
        "url": url,
    })
    return data
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    db_host: str = os.environ.get("MSSQL_HOST", "host.docker.internal")
    db_port: int = int(os.environ.get("MSSQL_PORT", "1433"))
    db_user: str = os.environ.get("MSSQL_USER", "sa")
    db_password: str = os.environ.get("MSSQL_PASSWORD", "")
    db_name: str = os.environ.get("MSSQL_DB", "tesis")

    dw_load_db: str = os.environ.get("DW_LOAD_DB") or os.environ.get("MSSQL_DB", "tesis")

    storage_dir: str = os.environ.get("STORAGE_DIR", "/data/inbox")

    airflow_base_url: str = os.environ.get("AIRFLOW_BASE_URL", "http://airflow-webserver:8080")
    airflow_user: str = os.environ.get("AIRFLOW_USER", "admin")
    airflow_password: str = os.environ.get("AIRFLOW_PASSWORD", "admin")

    app_jwt_secret: str = os.environ.get("APP_JWT_SECRET", "CHANGE_ME")
    allow_origins: str = os.environ.get("ALLOW_ORIGINS", "*")


settings = Settings()
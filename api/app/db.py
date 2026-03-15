import pyodbc
from api.app.settings import settings


def _conn(db_name: str):
    conn_str = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={settings.db_host},{settings.db_port};"
        f"DATABASE={db_name};"
        f"UID={settings.db_user};"
        f"PWD={settings.db_password};"
        "Encrypt=no;"
        "TrustServerCertificate=yes;"
    )
    return pyodbc.connect(conn_str, autocommit=True)


def _adapt_named_params(sql: str, params: dict | None):
    if not params:
        return sql, []

    values = []
    out = []
    i = 0

    while i < len(sql):
        ch = sql[i]

        if ch == ":":
            j = i + 1
            while j < len(sql) and (sql[j].isalnum() or sql[j] == "_"):
                j += 1

            key = sql[i + 1 : j]
            if key not in params:
                raise ValueError(f"Falta parámetro :{key}")

            out.append("?")
            values.append(params[key])
            i = j
            continue

        out.append(ch)
        i += 1

    return "".join(out), values


def exec_sql(db_name: str, sql: str, params: dict | None = None) -> None:
    sql2, vals = _adapt_named_params(sql, params)
    with _conn(db_name) as cn:
        cur = cn.cursor()
        cur.execute(sql2, vals)


def exec_one(db_name: str, sql: str, params: dict | None = None):
    sql2, vals = _adapt_named_params(sql, params)
    with _conn(db_name) as cn:
        cur = cn.cursor()
        cur.execute(sql2, vals)
        row = cur.fetchone()
        if not row:
            return None

        cols = [c[0] for c in cur.description]
        return dict(zip(cols, row))


def exec_all(db_name: str, sql: str, params: dict | None = None) -> list[dict]:
    sql2, vals = _adapt_named_params(sql, params)
    with _conn(db_name) as cn:
        cur = cn.cursor()
        cur.execute(sql2, vals)
        rows = cur.fetchall()
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, r)) for r in rows]
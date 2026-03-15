import time
import hashlib
from jose import jwt, JWTError
from fastapi import HTTPException

from api.app.settings import settings
from api.app.db import exec_sql, exec_one


def _ensure_users_table():
    exec_sql(
        settings.db_name,
        """
        IF OBJECT_ID('dbo.app_users', 'U') IS NULL
        BEGIN
            CREATE TABLE dbo.app_users (
                id INT IDENTITY(1,1) PRIMARY KEY,
                email NVARCHAR(255) NOT NULL UNIQUE,
                full_name NVARCHAR(255) NULL,
                password_sha256 NVARCHAR(64) NOT NULL,
                created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
            );
        END
        """,
        None,
    )


def _hash_password(password: str) -> str:
    return hashlib.sha256(password.encode("utf-8")).hexdigest()


def register_user(email: str, password: str, full_name: str | None):
    _ensure_users_table()

    exists = exec_one(
        settings.db_name,
        "SELECT id FROM dbo.app_users WHERE email=:email",
        {"email": email.lower()},
    )
    if exists:
        raise HTTPException(status_code=400, detail="El email ya existe")

    exec_sql(
        settings.db_name,
        """
        INSERT INTO dbo.app_users (email, full_name, password_sha256)
        VALUES (:email, :full_name, :pw)
        """,
        {"email": email.lower(), "full_name": full_name, "pw": _hash_password(password)},
    )


def login_user(email: str, password: str) -> str:
    _ensure_users_table()

    row = exec_one(
        settings.db_name,
        """
        SELECT id, email, full_name, password_sha256
        FROM dbo.app_users
        WHERE email=:email
        """,
        {"email": email.lower()},
    )
    if not row or row["password_sha256"] != _hash_password(password):
        raise HTTPException(status_code=401, detail="Credenciales inválidas")

    payload = {
        "sub": row["email"],
        "uid": row["id"],
        "name": row.get("full_name"),
        "iat": int(time.time()),
        "exp": int(time.time()) + 60 * 60 * 24,
    }
    return jwt.encode(payload, settings.app_jwt_secret, algorithm="HS256")


def get_current_user(authorization: str | None) -> dict:
    if not authorization:
        raise HTTPException(status_code=401, detail="Falta Authorization")

    parts = authorization.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise HTTPException(status_code=401, detail="Authorization inválido (Bearer)")

    token = parts[1].strip()
    try:
        payload = jwt.decode(token, settings.app_jwt_secret, algorithms=["HS256"])
    except JWTError:
        raise HTTPException(status_code=401, detail="Token inválido")

    email = payload.get("sub")
    if not email:
        raise HTTPException(status_code=401, detail="Token inválido")

    return {"email": email, "id": payload.get("uid"), "full_name": payload.get("name")}
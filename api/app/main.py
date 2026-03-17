import os
import uuid
import hashlib
from pathlib import Path
from typing import Optional, List, Dict, Any

from fastapi import FastAPI, UploadFile, File, HTTPException, Header
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

from api.app.settings import settings
from api.app.auth import register_user, login_user, get_current_user
from api.app.db import exec_sql, exec_one, exec_all
from api.app.airflow_client import trigger_dag

app = FastAPI(title="API Facturas", version="0.1")

origins = ["*"] if settings.allow_origins == "*" else [
    o.strip() for o in settings.allow_origins.split(",") if o.strip()
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
def health():
    return {
        "ok": True,
        "mssql_db": settings.db_name,
        "dw_load_db": settings.dw_load_db,
        "storage_dir": settings.storage_dir,
        "airflow_base_url": settings.airflow_base_url,
        "airflow_user_set": bool(getattr(settings, "airflow_user", None)),
    }


@app.post("/api/auth/register")
def api_register(payload: dict):
    email = payload.get("email")
    password = payload.get("password")
    full_name = payload.get("full_name")

    if not email or not password:
        raise HTTPException(status_code=400, detail="email y password requeridos")

    register_user(email=email, password=password, full_name=full_name)
    return {"ok": True}


@app.post("/api/auth/login")
def api_login(payload: dict):
    email = payload.get("email")
    password = payload.get("password")

    if not email or not password:
        raise HTTPException(status_code=400, detail="email y password requeridos")

    token = login_user(email=email, password=password)
    return {"access_token": token, "token_type": "bearer"}


@app.get("/api/me")
def api_me(authorization: Optional[str] = Header(default=None)):
    return get_current_user(authorization)


def _save_file_and_trigger_dag(
    *,
    file: UploadFile,
    user_email: str,
    force_ocr: bool,
    document_type_hint: Optional[str],
) -> Dict[str, Any]:
    invoice_uid = str(uuid.uuid4())

    storage_dir = Path(settings.storage_dir)
    storage_dir.mkdir(parents=True, exist_ok=True)

    original_name = file.filename or "documento"
    ext = (original_name.split(".")[-1] if "." in original_name else "bin").lower()
    safe_name = f"{invoice_uid}.{ext}"
    target_path = storage_dir / safe_name

    content = file.file.read()
    sha = hashlib.sha256(content).hexdigest()
    target_path.write_bytes(content)

    exec_sql(
        settings.dw_load_db,
        """
        INSERT INTO dw_load.invoice_inbox
        (
            invoice_uid,
            created_by_email,
            original_filename,
            content_type,
            file_ext,
            file_path,
            file_sha256,
            status,
            airflow_dag_id
        )
        VALUES
        (
            :invoice_uid,
            :created_by_email,
            :original_filename,
            :content_type,
            :file_ext,
            :file_path,
            :file_sha256,
            'RECEIVED',
            'dag_facturas_ingesta'
        )
        """,
        {
            "invoice_uid": invoice_uid,
            "created_by_email": user_email,
            "original_filename": original_name,
            "content_type": file.content_type or "application/octet-stream",
            "file_ext": ext,
            "file_path": safe_name,
            "file_sha256": sha,
        },
    )

    dag_resp = trigger_dag(
        "dag_facturas_ingesta",
        {
            "invoice_uid": invoice_uid,
            "document_type_hint": document_type_hint,
            "force_ocr": force_ocr,
        },
    )

    if not dag_resp.get("ok"):
        exec_sql(
            settings.dw_load_db,
            """
            UPDATE dw_load.invoice_inbox
            SET status='ERROR',
                error_message=:e
            WHERE invoice_uid=:uid
            """,
            {
                "e": f"Airflow trigger failed: {dag_resp.get('status')} {dag_resp.get('raw')}",
                "uid": invoice_uid,
            },
        )

        return {
            "ok": False,
            "invoice_uid": invoice_uid,
            "filename": original_name,
            "airflow": dag_resp,
        }

    run_id = dag_resp.get("dag_run_id") or dag_resp.get("run_id")
    if run_id:
        exec_sql(
            settings.dw_load_db,
            """
            UPDATE dw_load.invoice_inbox
            SET airflow_run_id=:rid
            WHERE invoice_uid=:uid
            """,
            {"rid": run_id, "uid": invoice_uid},
        )

    return {
        "ok": True,
        "invoice_uid": invoice_uid,
        "filename": original_name,
        "airflow": dag_resp,
    }


@app.post("/api/invoices")
async def upload_invoice(
    force_ocr: bool = False,
    document_type_hint: Optional[str] = None,
    authorization: Optional[str] = Header(default=None),
    file: UploadFile = File(...),
):
    user = get_current_user(authorization)

    result = _save_file_and_trigger_dag(
        file=file,
        user_email=user["email"],
        force_ocr=force_ocr,
        document_type_hint=document_type_hint,
    )

    if not result["ok"]:
        raise HTTPException(status_code=502, detail=result)

    return {
        "status": 200,
        **result,
    }


@app.post("/api/invoices/bulk")
async def upload_invoices_bulk(
    force_ocr: bool = False,
    document_type_hint: Optional[str] = None,
    authorization: Optional[str] = Header(default=None),
    files: List[UploadFile] = File(...),
):
    user = get_current_user(authorization)

    if not files:
        raise HTTPException(status_code=400, detail="Debe enviar al menos 1 archivo")

    if len(files) > 10:
        raise HTTPException(status_code=400, detail="Solo se permiten hasta 10 archivos por envío")

    results: List[Dict[str, Any]] = []

    for file in files:
        try:
            result = _save_file_and_trigger_dag(
                file=file,
                user_email=user["email"],
                force_ocr=force_ocr,
                document_type_hint=document_type_hint,
            )
            results.append(result)
        except Exception as e:
            results.append(
                {
                    "ok": False,
                    "filename": file.filename or "documento",
                    "error": str(e),
                }
            )

    total = len(results)
    ok_count = sum(1 for r in results if r.get("ok"))
    error_count = total - ok_count

    return {
        "ok": error_count == 0,
        "total": total,
        "ok_count": ok_count,
        "error_count": error_count,
        "items": results,
    }


@app.get("/api/invoices/{invoice_uid}")
def get_invoice(invoice_uid: str, authorization: Optional[str] = Header(default=None)):
    _ = get_current_user(authorization)

    row = exec_one(
        settings.dw_load_db,
        """
        SELECT
            invoice_uid,
            created_at,
            created_by_email,
            original_filename,
            status,
            error_message,
            airflow_run_id
        FROM dw_load.invoice_inbox
        WHERE invoice_uid=:uid
        """,
        {"uid": invoice_uid},
    )

    if not row:
        raise HTTPException(status_code=404, detail="No existe")

    return row


@app.get("/api/history")
def get_history(authorization: Optional[str] = Header(default=None)):
    user = get_current_user(authorization)

    role = user.get("role_name") or user.get("role") or "user"

    if role == "admin" or user["email"].lower() == "admin@admin.com":
        sql = """
        SELECT TOP 200 *
        FROM dw.vw_document_history
        ORDER BY created_at DESC
        """
        return exec_all(settings.dw_load_db, sql)

    sql = """
    SELECT TOP 200 *
    FROM dw.vw_document_history
    WHERE created_by_email = :email
    ORDER BY created_at DESC
    """
    return exec_all(settings.dw_load_db, sql, {"email": user["email"]})


if os.path.isdir("/web"):
    app.mount("/", StaticFiles(directory="/web", html=True), name="web")
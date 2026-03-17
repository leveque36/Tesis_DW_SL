import os
import re
import json
import requests
from decimal import Decimal, InvalidOperation
from datetime import datetime
from pathlib import Path
from typing import Optional, Dict, Any, List

from sqlalchemy import create_engine, text
from PyPDF2 import PdfReader

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context


# =========================================================
# SQL SERVER ENGINE
# =========================================================

def _mssql_engine():
    host = os.environ["MSSQL_HOST"]
    port = os.environ.get("MSSQL_PORT", "1433")
    user = os.environ["MSSQL_USER"]
    password = os.environ["MSSQL_PASSWORD"]
    db = os.environ["MSSQL_DB"]

    return create_engine(
        f"mssql+pyodbc://{user}:{password}@{host}:{port}/{db}"
        "?driver=ODBC+Driver+18+for+SQL+Server"
        "&TrustServerCertificate=yes"
    )


# =========================================================
# HELPERS
# =========================================================

def _looks_like_char_per_line(text_value: str) -> bool:
    if not text_value:
        return False

    n = len(text_value)
    nl = text_value.count("\n")
    if nl / max(n, 1) < 0.20:
        return False

    lines = [ln for ln in text_value.splitlines() if ln.strip()]
    if not lines:
        return False

    one_char = sum(1 for ln in lines if len(ln.strip()) == 1)
    return one_char / len(lines) > 0.50


def _pdf_extract_text(pdf_path: Path) -> str:
    reader = PdfReader(str(pdf_path))
    pages = []

    for p in reader.pages:
        pages.append(p.extract_text() or "")

    combined = "\n".join(pages).strip()

    if _looks_like_char_per_line(combined):
        combined = combined.replace("\n", " ")

    return combined


def _collapse_spaced_segment(value: Optional[str]) -> Optional[str]:
    if not value:
        return None

    t = re.sub(r"\s+", " ", value).strip()

    for _ in range(20):
        new_t = re.sub(r"(?<=[A-Za-zÁÉÍÓÚÑáéíóúñ0-9])\s(?=[A-Za-zÁÉÍÓÚÑáéíóúñ0-9])", "", t)
        if new_t == t:
            break
        t = new_t

    t = re.sub(r"(?<=\d)\s*/\s*(?=\d)", "/", t)
    t = re.sub(r"(?<=\d)\s*,\s*(?=\d)", ",", t)
    t = re.sub(r"(?<=\d)\s*\.\s*(?=\d)", ".", t)
    t = re.sub(r"(?<=\d)\s*-\s*(?=\d)", "-", t)

    t = t.replace("C.U.I.T", "C.U.I.T.")
    t = re.sub(r"\s+", " ", t).strip()
    return t


def _parse_decimal_ar(value: Optional[str]) -> Optional[Decimal]:
    if not value:
        return None

    txt = value.strip()

    if "," in txt and "." in txt:
        if txt.rfind(".") > txt.rfind(","):
            txt = txt.replace(",", "")
        else:
            txt = txt.replace(".", "").replace(",", ".")
    elif "," in txt and "." not in txt:
        txt = txt.replace(",", ".")

    txt = re.sub(r"[^0-9.\-]", "", txt)

    if not txt:
        return None

    try:
        return Decimal(txt)
    except InvalidOperation:
        return None


def _parse_date_ddmmyyyy(value: Optional[str]) -> Optional[str]:
    if not value:
        return None

    try:
        dt = datetime.strptime(value, "%d/%m/%Y")
        return dt.strftime("%Y-%m-%d")
    except Exception:
        return None


def _find_first(pattern: str, text_value: str, flags=0) -> Optional[str]:
    m = re.search(pattern, text_value, flags)
    return m.group(1).strip() if m else None


def _safe_upper(value: Optional[str]) -> str:
    return (value or "").upper()


def _detect_document_type(raw_text: str, hint: Optional[str]) -> str:
    hint_up = _safe_upper(hint)
    txt_up = _safe_upper(raw_text)

    if hint_up in {"FACTURA", "ORDEN_PAGO", "OTRO"}:
        return hint_up

    if "ORDENDEPAGO" in txt_up or "ORDEN DE PAGO" in txt_up or "O/P" in txt_up:
        return "ORDEN_PAGO"

    if "FACTURA" in txt_up:
        return "FACTURA"

    return "OTRO"


def _parse_canonical_fields(raw_text: str, document_type_hint: Optional[str]) -> Dict[str, Any]:
    raw_flat = re.sub(r"\s+", " ", raw_text).strip()
    doc_type = _detect_document_type(raw_flat, document_type_hint)

    document_number = _collapse_spaced_segment(
        _find_first(
            r"O\s*r\s*d\s*e\s*n\s*d\s*e\s*P\s*a\s*g\s*o\s*N\s*[º°o]?\s*:\s*([0-9\s]+)",
            raw_flat,
            re.IGNORECASE,
        )
    )

    supplier_name = None

    supplier_block = _find_first(
        r"P\s*r\s*o\s*v\s*e\s*e\s*d\s*o\s*r\s*:\s*(.*?)\s*F\s*e\s*c\s*h\s*a\s*:",
        raw_flat,
        re.IGNORECASE,
    )
    supplier_name = _collapse_spaced_segment(supplier_block)

    if supplier_name:
        supplier_name = re.sub(r"^\d+\s*", "", supplier_name).strip()

    if not supplier_name:
        supplier_block = _find_first(
            r"P\s*r\s*o\s*v\s*e\s*e\s*d\s*o\s*r\s*:\s*(.*?)\s*C\s*\.\s*U\s*\.\s*I\s*\.\s*T\s*\.\s*:",
            raw_flat,
            re.IGNORECASE,
        )
        supplier_name = _collapse_spaced_segment(supplier_block)
        if supplier_name:
            supplier_name = re.sub(r"^\d+\s*", "", supplier_name).strip()

    if supplier_name:
        supplier_name = re.sub(r"\s+", " ", supplier_name).strip()
        if supplier_name == "":
            supplier_name = None

    supplier_tax_id = _collapse_spaced_segment(
        _find_first(
            r"C\s*\.\s*U\s*\.\s*I\s*\.\s*T\s*\.\s*:\s*([0-9\s\-]+)",
            raw_flat,
            re.IGNORECASE,
        )
    )

    issue_date_raw = _collapse_spaced_segment(
        _find_first(
            r"F\s*e\s*c\s*h\s*a\s*:\s*([0-9\s/]+)",
            raw_flat,
            re.IGNORECASE,
        )
    )
    issue_date = _parse_date_ddmmyyyy(issue_date_raw)

    total_raw = _collapse_spaced_segment(
        _find_first(
            r"T\s*O\s*T\s*A\s*L\s*:\s*([0-9\s,\.]+)",
            raw_flat,
            re.IGNORECASE,
        )
    ) or _collapse_spaced_segment(
        _find_first(
            r"N\s*E\s*T\s*O\s*A\s*A\s*B\s*O\s*N\s*A\s*R\s*:\s*([0-9\s,\.]+)",
            raw_flat,
            re.IGNORECASE,
        )
    ) or _collapse_spaced_segment(
        _find_first(
            r"T\s*O\s*T\s*A\s*L\s*N\s*E\s*T\s*O\s*P\s*A\s*G\s*A\s*D\s*O\s*([0-9\s,\.]+)",
            raw_flat,
            re.IGNORECASE,
        )
    )

    total_amount = _parse_decimal_ar(total_raw)
    net_amount = total_amount

    account_block = _find_first(
        r"C\s*u\s*e\s*n\s*t\s*a\s*D\s*e\s*s\s*c\s*r\s*i\s*p\s*c\s*i[oó]\s*n\s*I\s*m\s*p\s*o\s*r\s*t\s*e\s*(.*?)\s*T\s*O\s*T\s*A\s*L\s*N\s*E\s*T\s*O\s*P\s*A\s*G\s*A\s*D\s*O",
        raw_flat,
        re.IGNORECASE,
    )

    bank_account_code = None
    bank_account_desc = None
    if account_block:
        account_compact = _collapse_spaced_segment(account_block)
        if account_compact:
            m_acc = re.search(r"^([0-9]{6,12})(.+?)([0-9][0-9,\.]+)$", account_compact)
            if m_acc:
                bank_account_code = m_acc.group(1).strip()
                bank_account_desc = m_acc.group(2).strip()

    lines_data: List[Dict[str, Any]] = []
    imput_block = _find_first(
        r"I\s*M\s*P\s*U\s*T\s*A\s*C\s*I\s*O\s*N\s*(.*?)\s*P\s*A\s*G\s*O\s*A\s*C\s*U\s*E\s*N\s*T\s*A",
        raw_flat,
        re.IGNORECASE,
    )

    if imput_block:
        imput_compact = _collapse_spaced_segment(imput_block)

        if imput_compact:
            line_pattern = re.compile(
                r"\b(FAC|NC|ND|REC|ITEM|RETENCION|RET)([A-Z0-9\/\-]+?)(\d{2}/\d{2}/\d{4})([0-9][0-9,\.]+)",
                re.IGNORECASE,
            )

            for i, m in enumerate(line_pattern.finditer(imput_compact), start=1):
                comp_type = m.group(1).upper()
                comp_number = m.group(2).strip()
                comp_date = _parse_date_ddmmyyyy(m.group(3))
                amount = _parse_decimal_ar(m.group(4))

                lines_data.append(
                    {
                        "line_number": i,
                        "line_type_code": comp_type,
                        "comp_type": comp_type,
                        "comp_number": comp_number,
                        "comp_date": comp_date,
                        "due_date": comp_date,
                        "description": f"Imputación documento {comp_type}",
                        "amount": float(amount) if amount is not None else None,
                    }
                )

    if doc_type == "ORDEN_PAGO" and not lines_data and document_number and issue_date and total_amount is not None:
        lines_data.append(
            {
                "line_number": 1,
                "line_type_code": "OP",
                "comp_type": "OP",
                "comp_number": document_number,
                "comp_date": issue_date,
                "due_date": issue_date,
                "description": "Línea fallback orden de pago",
                "amount": float(total_amount),
            }
        )

    return {
        "document_type_code": doc_type,
        "document_number": document_number,
        "supplier_name": supplier_name,
        "supplier_tax_id": supplier_tax_id,
        "document_date": issue_date,
        "due_date": issue_date,
        "total_amount": float(total_amount) if total_amount is not None else None,
        "net_amount": float(net_amount) if net_amount is not None else None,
        "currency_code": "ARS",
        "bank_account_code": bank_account_code,
        "bank_account_desc": bank_account_desc,
        "raw_excerpt": raw_flat[:1200],
        "lines": lines_data,
    }


def _resolve_pdf_path(base_dir: Path, file_path_value: str) -> Path:
    candidate_1 = base_dir / file_path_value
    candidate_2 = base_dir / "inbox" / file_path_value

    if candidate_1.exists():
        return candidate_1
    if candidate_2.exists():
        return candidate_2

    return candidate_1


def _set_inbox_error(invoice_uid: str, error_message: str) -> None:
    engine = _mssql_engine()
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                UPDATE dw_load.invoice_inbox
                SET status = 'ERROR',
                    error_message = :error_message
                WHERE invoice_uid = :invoice_uid
                """
            ),
            {
                "invoice_uid": invoice_uid,
                "error_message": error_message[:4000] if error_message else None,
            },
        )


# =========================================================
# POWER BI HELPERS
# =========================================================

def _powerbi_access_token() -> str:
    tenant_id = os.environ["POWERBI_TENANT_ID"]
    client_id = os.environ["POWERBI_CLIENT_ID"]
    client_secret = os.environ["POWERBI_CLIENT_SECRET"]

    token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"

    data = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
        "scope": "https://analysis.windows.net/powerbi/api/.default",
    }

    r = requests.post(token_url, data=data, timeout=30)
    r.raise_for_status()

    payload = r.json()
    access_token = payload.get("access_token")
    if not access_token:
        raise RuntimeError(f"No se obtuvo access_token de Power BI: {payload}")

    return access_token


def _trigger_powerbi_refresh_workspace_dataset() -> dict:
    workspace_id = os.environ["POWERBI_WORKSPACE_ID"]
    dataset_id = os.environ["POWERBI_DATASET_ID"]
    access_token = _powerbi_access_token()

    url = (
        f"https://api.powerbi.com/v1.0/myorg/groups/"
        f"{workspace_id}/datasets/{dataset_id}/refreshes"
    )

    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json",
    }

    body = {
        "notifyOption": "NoNotification",
    }

    r = requests.post(url, headers=headers, json=body, timeout=30)

    if r.status_code not in (200, 202):
        raise RuntimeError(f"Error refrescando Power BI: {r.status_code} - {r.text}")

    try:
        return {
            "ok": True,
            "status_code": r.status_code,
            "body": r.json() if r.text.strip() else {},
        }
    except Exception:
        return {
            "ok": True,
            "status_code": r.status_code,
            "body": r.text,
        }


# =========================================================
# DAG
# =========================================================

@dag(
    dag_id="dag_facturas_ingesta",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["facturas", "dw"],
)
def dag_facturas_ingesta():

    @task
    def get_invoice_uid() -> str:
        ctx = get_current_context()
        conf = ctx["dag_run"].conf or {}

        invoice_uid = conf.get("invoice_uid")
        if not invoice_uid:
            raise ValueError("Falta invoice_uid")

        return str(invoice_uid)

    @task
    def parse_op(invoice_uid: str) -> str:
        ctx = get_current_context()
        conf = ctx["dag_run"].conf or {}
        document_type_hint = conf.get("document_type_hint")

        try:
            engine = _mssql_engine()

            with engine.begin() as conn:
                row = conn.execute(
                    text(
                        """
                        SELECT
                            invoice_uid,
                            created_by_email,
                            original_filename,
                            content_type,
                            file_ext,
                            file_path,
                            file_sha256,
                            status,
                            airflow_run_id
                        FROM dw_load.invoice_inbox
                        WHERE invoice_uid = :uid
                        """
                    ),
                    {"uid": invoice_uid},
                ).mappings().first()

            if not row:
                raise ValueError(f"No existe invoice_uid {invoice_uid} en dw_load.invoice_inbox")

            file_path = str(row["file_path"])
            base_dir = Path(os.environ["FACTURAS_DATA_DIR"])
            pdf_path = _resolve_pdf_path(base_dir, file_path)

            if not pdf_path.exists():
                raise FileNotFoundError(str(pdf_path))

            raw_text = _pdf_extract_text(pdf_path)
            parsed = _parse_canonical_fields(raw_text=raw_text, document_type_hint=document_type_hint)

            with engine.begin() as conn:
                conn.execute(
                    text(
                        """
                        MERGE dw_transform.invoice_document AS T
                        USING (SELECT :invoice_uid AS invoice_uid) AS S
                        ON T.invoice_uid = S.invoice_uid
                        WHEN MATCHED THEN
                            UPDATE SET
                                extracted_text = :extracted_text,
                                extracted_json = :extracted_json,
                                parse_status = 'PARSED',
                                parsed_at = SYSUTCDATETIME(),
                                document_type_code = :document_type_code,
                                document_number = :document_number,
                                supplier_name = :supplier_name,
                                supplier_tax_id = :supplier_tax_id,
                                document_date = :document_date,
                                due_date = :due_date,
                                total_amount = :total_amount,
                                net_amount = :net_amount,
                                currency_code = :currency_code,
                                bank_account_code = :bank_account_code,
                                bank_account_desc = :bank_account_desc,
                                parse_error_message = NULL
                        WHEN NOT MATCHED THEN
                            INSERT (
                                invoice_uid,
                                extracted_text,
                                extracted_json,
                                parse_status,
                                parsed_at,
                                document_type_code,
                                document_number,
                                supplier_name,
                                supplier_tax_id,
                                document_date,
                                due_date,
                                total_amount,
                                net_amount,
                                currency_code,
                                bank_account_code,
                                bank_account_desc,
                                parse_error_message
                            )
                            VALUES (
                                :invoice_uid,
                                :extracted_text,
                                :extracted_json,
                                'PARSED',
                                SYSUTCDATETIME(),
                                :document_type_code,
                                :document_number,
                                :supplier_name,
                                :supplier_tax_id,
                                :document_date,
                                :due_date,
                                :total_amount,
                                :net_amount,
                                :currency_code,
                                :bank_account_code,
                                :bank_account_desc,
                                NULL
                            );
                        """
                    ),
                    {
                        "invoice_uid": invoice_uid,
                        "extracted_text": raw_text,
                        "extracted_json": json.dumps(parsed, ensure_ascii=False),
                        "document_type_code": parsed.get("document_type_code"),
                        "document_number": parsed.get("document_number"),
                        "supplier_name": parsed.get("supplier_name"),
                        "supplier_tax_id": parsed.get("supplier_tax_id"),
                        "document_date": parsed.get("document_date"),
                        "due_date": parsed.get("due_date"),
                        "total_amount": parsed.get("total_amount"),
                        "net_amount": parsed.get("net_amount"),
                        "currency_code": parsed.get("currency_code"),
                        "bank_account_code": parsed.get("bank_account_code"),
                        "bank_account_desc": parsed.get("bank_account_desc"),
                    },
                )

                conn.execute(
                    text(
                        """
                        DELETE FROM dw_transform.invoice_document_line
                        WHERE invoice_uid = :invoice_uid
                        """
                    ),
                    {"invoice_uid": invoice_uid},
                )

                for line in parsed.get("lines", []):
                    conn.execute(
                        text(
                            """
                            INSERT INTO dw_transform.invoice_document_line
                            (
                                invoice_uid,
                                line_number,
                                line_type_code,
                                comp_type,
                                comp_number,
                                comp_date,
                                due_date,
                                description,
                                amount,
                                created_at,
                                updated_at
                            )
                            VALUES
                            (
                                :invoice_uid,
                                :line_number,
                                :line_type_code,
                                :comp_type,
                                :comp_number,
                                :comp_date,
                                :due_date,
                                :description,
                                :amount,
                                SYSUTCDATETIME(),
                                SYSUTCDATETIME()
                            )
                            """
                        ),
                        {
                            "invoice_uid": invoice_uid,
                            "line_number": line.get("line_number"),
                            "line_type_code": line.get("line_type_code"),
                            "comp_type": line.get("comp_type"),
                            "comp_number": line.get("comp_number"),
                            "comp_date": line.get("comp_date"),
                            "due_date": line.get("due_date"),
                            "description": line.get("description"),
                            "amount": line.get("amount"),
                        },
                    )

                conn.execute(
                    text(
                        """
                        UPDATE dw_load.invoice_inbox
                        SET status = 'PARSED',
                            error_message = NULL
                        WHERE invoice_uid = :invoice_uid
                        """
                    ),
                    {"invoice_uid": invoice_uid},
                )

            return invoice_uid

        except Exception as e:
            _set_inbox_error(invoice_uid, f"parse_op - {type(e).__name__}: {e}")
            raise

    @task
    def transform_dims(invoice_uid: str) -> str:
        try:
            engine = _mssql_engine()

            with engine.begin() as conn:
                conn.execute(
                    text(
                        """
                        MERGE dw.dim_user AS T
                        USING (
                            SELECT
                                email AS user_email,
                                full_name AS user_name,
                                CAST(NULL AS NVARCHAR(100)) AS role_name,
                                CAST(1 AS BIT) AS is_active
                            FROM dbo.app_users
                        ) AS S
                        ON T.user_email = S.user_email
                        WHEN MATCHED THEN
                            UPDATE SET
                                T.user_name = S.user_name,
                                T.role_name = S.role_name,
                                T.is_active = S.is_active,
                                T.updated_at = SYSUTCDATETIME()
                        WHEN NOT MATCHED THEN
                            INSERT (user_email, user_name, role_name, is_active)
                            VALUES (S.user_email, S.user_name, S.role_name, S.is_active);
                        """
                    )
                )

                conn.execute(
                    text(
                        """
                        MERGE dw.dim_party AS T
                        USING (
                            SELECT DISTINCT
                                COALESCE(NULLIF(LTRIM(RTRIM(supplier_name)), ''), supplier_tax_id) AS party_name,
                                supplier_tax_id AS tax_id
                            FROM dw_transform.invoice_document
                            WHERE invoice_uid = :invoice_uid
                              AND supplier_tax_id IS NOT NULL
                        ) AS S
                        ON ISNULL(T.tax_id, '') = ISNULL(S.tax_id, '')
                        WHEN MATCHED THEN
                            UPDATE SET
                                T.updated_at = SYSUTCDATETIME()
                        WHEN NOT MATCHED THEN
                            INSERT (
                                party_name,
                                tax_id,
                                party_type,
                                created_at,
                                updated_at
                            )
                            VALUES (
                                S.party_name,
                                S.tax_id,
                                'PROVEEDOR',
                                SYSUTCDATETIME(),
                                SYSUTCDATETIME()
                            );
                        """
                    ),
                    {"invoice_uid": invoice_uid},
                )

                conn.execute(
                    text(
                        """
                        MERGE dw.dim_bank_account AS T
                        USING (
                            SELECT DISTINCT
                                bank_account_code AS account_code,
                                bank_account_desc AS account_description
                            FROM dw_transform.invoice_document
                            WHERE invoice_uid = :invoice_uid
                              AND bank_account_code IS NOT NULL
                        ) AS S
                        ON T.account_code = S.account_code
                           AND ISNULL(T.account_description, '') = ISNULL(S.account_description, '')
                        WHEN NOT MATCHED THEN
                            INSERT (
                                account_code,
                                account_description,
                                created_at
                            )
                            VALUES (
                                S.account_code,
                                S.account_description,
                                SYSUTCDATETIME()
                            );
                        """
                    ),
                    {"invoice_uid": invoice_uid},
                )

            return invoice_uid

        except Exception as e:
            _set_inbox_error(invoice_uid, f"transform_dims - {type(e).__name__}: {e}")
            raise

    @task
    def load_facts(invoice_uid: str) -> Dict[str, Any]:
        ctx = get_current_context()
        conf = ctx["dag_run"].conf or {}
        force_ocr = bool(conf.get("force_ocr", False))

        try:
            engine = _mssql_engine()

            with engine.begin() as conn:
                conn.execute(
                    text(
                        """
                        MERGE dw.fact_document AS T
                        USING (
                            SELECT
                                i.invoice_uid,
                                ddt.document_type_id,
                                dp.party_id AS issuer_party_id,
                                CAST(NULL AS INT) AS receiver_party_id,
                                t.document_number,
                                t.document_date AS issue_date,
                                t.total_amount,
                                t.currency_code,
                                CONVERT(CHAR(64), HASHBYTES('SHA2_256',
                                    CONCAT(
                                        ISNULL(CONVERT(NVARCHAR(36), i.invoice_uid), ''),
                                        '|',
                                        ISNULL(t.document_number, ''),
                                        '|',
                                        ISNULL(t.supplier_name, ''),
                                        '|',
                                        ISNULL(CONVERT(NVARCHAR(30), t.total_amount), '')
                                    )
                                ), 2) AS business_key_sha256,
                                t.extracted_json AS payload,
                                t.net_amount,
                                ds.status_id,
                                du.user_id,
                                dba.bank_account_id
                            FROM dw_load.invoice_inbox i
                            INNER JOIN dw_transform.invoice_document t
                                ON i.invoice_uid = t.invoice_uid
                            INNER JOIN dw.dim_document_type ddt
                                ON ddt.document_type_code = t.document_type_code
                            LEFT JOIN dw.dim_party dp
                                ON ISNULL(dp.tax_id, '') = ISNULL(t.supplier_tax_id, '')
                            LEFT JOIN dw.dim_status ds
                                ON ds.status_code = 'PARSED'
                            LEFT JOIN dw.dim_user du
                                ON du.user_email = i.created_by_email
                            LEFT JOIN dw.dim_bank_account dba
                                ON dba.account_code = t.bank_account_code
                               AND ISNULL(dba.account_description, '') = ISNULL(t.bank_account_desc, '')
                            WHERE i.invoice_uid = :invoice_uid
                        ) AS S
                        ON T.invoice_uid = S.invoice_uid
                        WHEN MATCHED THEN
                            UPDATE SET
                                document_type_id = S.document_type_id,
                                issuer_party_id = S.issuer_party_id,
                                receiver_party_id = S.receiver_party_id,
                                document_number = S.document_number,
                                issue_date = S.issue_date,
                                total_amount = S.total_amount,
                                currency_code = S.currency_code,
                                business_key_sha256 = S.business_key_sha256,
                                payload = S.payload,
                                net_amount = S.net_amount,
                                status_id = S.status_id,
                                user_id = S.user_id,
                                bank_account_id = S.bank_account_id,
                                updated_at = SYSUTCDATETIME()
                        WHEN NOT MATCHED THEN
                            INSERT (
                                invoice_uid,
                                document_type_id,
                                issuer_party_id,
                                receiver_party_id,
                                document_number,
                                issue_date,
                                total_amount,
                                currency_code,
                                business_key_sha256,
                                payload,
                                created_at,
                                updated_at,
                                net_amount,
                                status_id,
                                user_id,
                                bank_account_id
                            )
                            VALUES (
                                S.invoice_uid,
                                S.document_type_id,
                                S.issuer_party_id,
                                S.receiver_party_id,
                                S.document_number,
                                S.issue_date,
                                S.total_amount,
                                S.currency_code,
                                S.business_key_sha256,
                                S.payload,
                                SYSUTCDATETIME(),
                                SYSUTCDATETIME(),
                                S.net_amount,
                                S.status_id,
                                S.user_id,
                                S.bank_account_id
                            );
                        """
                    ),
                    {"invoice_uid": invoice_uid},
                )

                conn.execute(
                    text(
                        """
                        DELETE FROM dw.fact_document_line
                        WHERE invoice_uid = :invoice_uid
                        """
                    ),
                    {"invoice_uid": invoice_uid},
                )

                conn.execute(
                    text(
                        """
                        INSERT INTO dw.fact_document_line
                        (
                            invoice_uid,
                            line_number,
                            line_type_code,
                            comp_type,
                            comp_number,
                            comp_date,
                            due_date,
                            description,
                            amount,
                            created_at,
                            updated_at
                        )
                        SELECT
                            invoice_uid,
                            line_number,
                            line_type_code,
                            comp_type,
                            comp_number,
                            comp_date,
                            due_date,
                            description,
                            amount,
                            SYSUTCDATETIME(),
                            SYSUTCDATETIME()
                        FROM dw_transform.invoice_document_line
                        WHERE invoice_uid = :invoice_uid
                        """
                    ),
                    {"invoice_uid": invoice_uid},
                )

                conn.execute(
                    text(
                        """
                        UPDATE dw_load.invoice_inbox
                        SET status = 'LOADED',
                            error_message = NULL
                        WHERE invoice_uid = :invoice_uid
                        """
                    ),
                    {"invoice_uid": invoice_uid},
                )

                conn.execute(
                    text(
                        """
                        UPDATE fd
                        SET fd.status_id = ds.status_id,
                            fd.updated_at = SYSUTCDATETIME()
                        FROM dw.fact_document fd
                        INNER JOIN dw.dim_status ds
                            ON ds.status_code = 'LOADED'
                        WHERE fd.invoice_uid = :invoice_uid
                        """
                    ),
                    {"invoice_uid": invoice_uid},
                )

            return {
                "ok": True,
                "invoice_uid": invoice_uid,
                "force_ocr": force_ocr,
            }

        except Exception as e:
            _set_inbox_error(invoice_uid, f"load_facts - {type(e).__name__}: {e}")
            raise

    @task
    def refresh_powerbi_if_enabled(load_result: Dict[str, Any]) -> Dict[str, Any]:
        refresh_enabled = os.environ.get("POWERBI_REFRESH_AFTER_LOAD", "false").lower() == "true"

        if not refresh_enabled:
            print("Power BI refresh deshabilitado por configuración.")
            return load_result

        required_envs = [
            "POWERBI_TENANT_ID",
            "POWERBI_CLIENT_ID",
            "POWERBI_CLIENT_SECRET",
            "POWERBI_WORKSPACE_ID",
            "POWERBI_DATASET_ID",
        ]

        missing = [env_name for env_name in required_envs if not os.environ.get(env_name)]
        if missing:
            print(f"No se refresca Power BI porque faltan variables: {', '.join(missing)}")
            return load_result

        resp = _trigger_powerbi_refresh_workspace_dataset()
        print(f"Power BI refresh lanzado correctamente: {resp}")

        return {
            **load_result,
            "powerbi_refresh": resp,
        }

    uid = get_invoice_uid()
    parsed_uid = parse_op(uid)
    dims_uid = transform_dims(parsed_uid)
    facts_result = load_facts(dims_uid)
    refresh_powerbi_if_enabled(facts_result)


dag_facturas_ingesta()
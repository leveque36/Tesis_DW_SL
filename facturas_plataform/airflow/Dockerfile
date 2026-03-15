FROM apache/airflow:2.8.4

USER root

# Dependencias del sistema + ODBC
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
      curl ca-certificates gnupg \
      unixodbc unixodbc-dev \
      gcc g++; \
    rm -rf /var/lib/apt/lists/*

# (Opcional) Si NO VAS a instalar msodbcsql18, podés borrar todo esto.
# Pero lo ideal es tener el driver oficial de MS.
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends apt-transport-https; \
    mkdir -p /etc/apt/keyrings; \
    curl -fsSL https://packages.microsoft.com/keys/microsoft.asc \
      | gpg --dearmor -o /etc/apt/keyrings/microsoft.gpg; \
    chmod 644 /etc/apt/keyrings/microsoft.gpg; \
    echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/microsoft.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" \
      > /etc/apt/sources.list.d/mssql-release.list; \
    apt-get update; \
    ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18; \
    rm -rf /var/lib/apt/lists/*

USER airflow

# ✅ requirements de tus DAGs
COPY airflow/requirements.txt /requirements.txt

# ✅ constraints del Python que trae este Airflow image (3.8.19)
RUN pip install --no-cache-dir \
    -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.8.4/constraints-3.8.txt"
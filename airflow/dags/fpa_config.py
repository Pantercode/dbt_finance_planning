"""
Configuracao compartilhada pelas DAGs do projeto FP&A.

Centraliza caminhos, executaveis, o Asset de producao e as configuracoes do
Astronomer Cosmos, para que as DAGs contenham apenas a logica de orquestracao.

Todas as variaveis podem ser sobrescritas por variaveis de ambiente (definidas
no docker-compose.yml e no Dockerfile).
"""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

from airflow.sdk import Asset

# ---------------------------------------------------------------------------
# Caminhos e executaveis
# ---------------------------------------------------------------------------
PROJETO_DIR = Path(os.environ.get("FPA_PROJECT_DIR", "/opt/fpa/project"))
DBT_DIR = PROJETO_DIR / "dbt_fpa"
RAW_DIR = os.environ.get("FPA_RAW_DIR", str(PROJETO_DIR / "data" / "raw"))
WAREHOUSE_DIR = os.environ.get("FPA_WAREHOUSE_DIR", "/opt/fpa/warehouse")
EXPORTS_DIR = PROJETO_DIR / "exports"

DBT_BIN = os.environ.get("DBT_BIN", "/opt/dbt-venv/bin/dbt")
MF_BIN = os.environ.get("MF_BIN", "/opt/dbt-venv/bin/mf")
PYTHON_BIN = os.environ.get("PYTHON_BIN", "/opt/dbt-venv/bin/python")

MANIFEST_PATH = DBT_DIR / "target" / "manifest.json"

# Pool com 1 slot: serializa todo acesso ao arquivo DuckDB de producao
# (publicacao e consultas do Semantic Layer). Criado no servico airflow-init.
POOL_PRODUCAO = "duckdb_prod"

# ---------------------------------------------------------------------------
# Asset (antigo Dataset) que representa os marts publicados em producao.
# A DAG de WAP o atualiza (outlet) na etapa PUBLISH; a DAG de relatorios e
# agendada por ele (data-aware scheduling): roda sempre que ha nova publicacao.
# ---------------------------------------------------------------------------
ASSET_MARTS_PRODUCAO = Asset(
    name="fpa_prod_marts",
    uri=f"file://{WAREHOUSE_DIR}/fpa_prod.duckdb",
    group="fpa",
    extra={"esquemas": ["seeds", "marts", "reports", "snapshots"]},
)

# Variaveis de ambiente repassadas para todos os comandos dbt/mf/python.
AMBIENTE_DBT = {
    "FPA_PROJECT_DIR": str(PROJETO_DIR),
    "FPA_RAW_DIR": RAW_DIR,
    "FPA_WAREHOUSE_DIR": WAREHOUSE_DIR,
    "DBT_PROFILES_DIR": str(DBT_DIR),
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    "GX_ANALYTICS_ENABLED": "false",
    "PATH": "/opt/dbt-venv/bin:/usr/local/bin:/usr/bin:/bin",
}

ARGS_PADRAO = {
    "owner": "fpa",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

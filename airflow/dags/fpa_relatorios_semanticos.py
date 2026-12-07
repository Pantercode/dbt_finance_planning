"""
# fpa_relatorios_semanticos

Gera os relatorios padronizados a partir do **dbt Semantic Layer (MetricFlow)**
sempre que uma nova versao dos marts e publicada em producao.

* Agendamento orientado a dados (data-aware scheduling): a DAG nao tem horario;
  ela e disparada pelo Asset `fpa_prod_marts`, atualizado pela task
  `publish_producao` da DAG `fpa_wap_pipeline`.
* Para cada saved query definida em `dbt_fpa/models/marts/semantica/_saved_queries.yml`,
  executa `mf query --saved-query <nome> --csv` e grava o resultado em `exports/`.
* Todas as tasks usam o pool `duckdb_prod` (1 slot), pois leem o arquivo DuckDB de
  producao, que nao pode ser aberto enquanto uma publicacao estiver em andamento.

Por que usar o Semantic Layer em vez de SQL direto? Porque "EBITDA", "margem" ou
"inadimplencia" ficam definidos uma unica vez (no YAML de metricas) e qualquer
consumidor (este export, um BI, uma planilha) recebe exatamente o mesmo numero.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

from fpa_config import (
    AMBIENTE_DBT,
    ARGS_PADRAO,
    ASSET_MARTS_PRODUCAO,
    DBT_BIN,
    DBT_DIR,
    EXPORTS_DIR,
    MF_BIN,
    POOL_PRODUCAO,
)

SAVED_QUERIES = [
    "dre_mensal",
    "ebitda_previsto_vs_realizado",
    "aging_por_faixa",
    "inadimplencia_por_rating",
]

# O MetricFlow le o target do profiles.yml; DBT_TARGET=prod aponta para producao.
AMBIENTE_PRODUCAO = {**AMBIENTE_DBT, "DBT_TARGET": "prod"}

with DAG(
    dag_id="fpa_relatorios_semanticos",
    description="Exporta as saved queries do Semantic Layer apos cada publicacao",
    doc_md=__doc__,
    schedule=[ASSET_MARTS_PRODUCAO],
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=ARGS_PADRAO,
    tags=["fpa", "metricflow", "semantic-layer"],
) as dag:

    preparar_semantic_manifest = BashOperator(
        task_id="preparar_semantic_manifest",
        doc_md="Gera o semantic_manifest.json apontando para producao e valida as metricas.",
        bash_command=(
            f"mkdir -p {EXPORTS_DIR} && cd {DBT_DIR} "
            f"&& {DBT_BIN} parse --quiet && {MF_BIN} validate-configs --skip-dw"
        ),
        env=AMBIENTE_PRODUCAO,
        pool=POOL_PRODUCAO,
    )

    for nome in SAVED_QUERIES:
        exportar = BashOperator(
            task_id=f"exportar_{nome}",
            bash_command=(
                f"cd {DBT_DIR} && {MF_BIN} query --saved-query {nome} "
                f"--csv {EXPORTS_DIR}/{nome}.csv && wc -l {EXPORTS_DIR}/{nome}.csv"
            ),
            env=AMBIENTE_PRODUCAO,
            pool=POOL_PRODUCAO,
        )
        preparar_semantic_manifest >> exportar

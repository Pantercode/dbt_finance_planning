"""
# fpa_wap_pipeline

Pipeline diario de FP&A no padrao **Write-Audit-Publish (WAP)**.

| Etapa | Task | O que faz |
|---|---|---|
| Extracao | `extrair_dados_origem` | Gera/atualiza os Parquet das origens (simula as extracoes) |
| Preparacao | `dbt_deps` | Instala os pacotes dbt |
| Contratos | `validar_contratos` | `dbt parse` + verificacao ODCS x contratos dbt |
| **WRITE** | `write_dbt_audit` (Cosmos) | Uma task por seed/modelo/snapshot no banco **fpa_audit**, cada uma com seus testes (`dbt build` por no) |
| **AUDIT** | `audit_great_expectations` | Suites GX + verificacao da ultima execucao dbt + impressao digital das tabelas |
| **PUBLISH** | `publish_producao` | Macro `wap_publicar`: confere impressoes digitais e copia audit -> prod em uma transacao |
| Pos | `dbt_docs_generate` | Atualiza a documentacao com o catalogo de producao |

Garantias:
* Se qualquer teste dbt ou expectativa critica do GX falhar, **nada** e publicado.
* A producao (`fpa_prod.duckdb`) nunca fica em estado intermediario.
* Ao publicar, o Asset `fpa_prod_marts` e atualizado e dispara a DAG
  `fpa_relatorios_semanticos`.

Concorrencia: DuckDB aceita um unico processo escritor por arquivo. Por isso a DAG
usa `max_active_tasks=1` (o banco de auditoria e escrito por uma task de cada vez)
e o pool `duckdb_prod` (1 slot) serializa o acesso a producao entre DAGs.

Documentacao completa: `docs/07_orquestracao_airflow.md`.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import LoadMode, TestBehavior

from fpa_config import (
    AMBIENTE_DBT,
    ARGS_PADRAO,
    ASSET_MARTS_PRODUCAO,
    DBT_BIN,
    DBT_DIR,
    MANIFEST_PATH,
    POOL_PRODUCAO,
    PROJETO_DIR,
    PYTHON_BIN,
    RAW_DIR,
)

# ---------------------------------------------------------------------------
# Configuracao do Cosmos
# ---------------------------------------------------------------------------
# LoadMode.DBT_MANIFEST: o grafo e lido do manifest.json (gerado no airflow-init
# e atualizado pela task validar_contratos). E o modo mais rapido de parse da
# DAG: nao executa `dbt ls` a cada ciclo do dag-processor.
#
# TestBehavior.BUILD: cada no vira uma task `dbt build --select <no>`, ou seja,
# o modelo e materializado e testado (data tests e unit tests) na mesma
# invocacao. Um teste com falha interrompe os nos dependentes.
projeto_dbt = ProjectConfig(
    dbt_project_path=DBT_DIR,
    manifest_path=MANIFEST_PATH,
    project_name="fpa",
    install_dbt_deps=False,
    env_vars=AMBIENTE_DBT,
)

perfil_auditoria = ProfileConfig(
    profile_name="fpa",
    target_name="audit",
    profiles_yml_filepath=DBT_DIR / "profiles.yml",
)

execucao_dbt = ExecutionConfig(dbt_executable_path=DBT_BIN)

renderizacao = RenderConfig(
    load_method=LoadMode.DBT_MANIFEST,
    test_behavior=TestBehavior.BUILD,
    dbt_executable_path=DBT_BIN,
)


with DAG(
    dag_id="fpa_wap_pipeline",
    description="FP&A: DRE gerencial, aging e previsto x realizado com Write-Audit-Publish",
    doc_md=__doc__,
    schedule="0 6 * * 1-5",  # dias uteis, 06:00 (antes da abertura do expediente)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args=ARGS_PADRAO,
    tags=["fpa", "dbt", "duckdb", "wap", "great-expectations"],
) as dag:

    extrair_dados_origem = BashOperator(
        task_id="extrair_dados_origem",
        doc_md="Simula as extracoes do ERP, cobranca, planejamento e mercado (Parquet).",
        bash_command=f"{PYTHON_BIN} {PROJETO_DIR}/scripts/generate_data.py --saida {RAW_DIR}",
        env=AMBIENTE_DBT,
    )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"cd {DBT_DIR} && {DBT_BIN} deps --quiet",
        env=AMBIENTE_DBT,
    )

    validar_contratos = BashOperator(
        task_id="validar_contratos",
        doc_md=(
            "Gera o manifest e confere se os data contracts ODCS (contracts/odcs) "
            "estao sincronizados com os contratos aplicados nos modelos dbt."
        ),
        bash_command=(
            f"cd {DBT_DIR} && {DBT_BIN} parse --target audit --quiet "
            f"&& {PYTHON_BIN} {PROJETO_DIR}/scripts/check_odcs_contracts.py"
        ),
        env=AMBIENTE_DBT,
    )

    write_dbt_audit = DbtTaskGroup(
        group_id="write_dbt_audit",
        project_config=projeto_dbt,
        profile_config=perfil_auditoria,
        execution_config=execucao_dbt,
        render_config=renderizacao,
        operator_args={
            "install_deps": False,
            "env": AMBIENTE_DBT,
            "append_env": True,
        },
        default_args={"retries": 0},
    )

    audit_great_expectations = BashOperator(
        task_id="audit_great_expectations",
        doc_md=(
            "Executa as suites do Great Expectations sobre o banco de auditoria e "
            "registra o resultado (APROVADO/REPROVADO) e as impressoes digitais."
        ),
        bash_command=f"{PYTHON_BIN} {PROJETO_DIR}/quality/run_audit.py --run-id '{{{{ run_id }}}}'",
        env=AMBIENTE_DBT,
        retries=0,
    )

    publish_producao = BashOperator(
        task_id="publish_producao",
        doc_md="Publica de forma atomica as tabelas auditadas em fpa_prod.duckdb.",
        bash_command=(
            f"cd {DBT_DIR} && {DBT_BIN} run-operation wap_publicar --target prod "
            "--args \"{run_id: '{{ run_id }}'}\""
        ),
        env=AMBIENTE_DBT,
        pool=POOL_PRODUCAO,
        outlets=[ASSET_MARTS_PRODUCAO],
        retries=0,
    )

    dbt_docs_generate = BashOperator(
        task_id="dbt_docs_generate",
        bash_command=f"cd {DBT_DIR} && {DBT_BIN} docs generate --target prod --quiet",
        env=AMBIENTE_DBT,
        pool=POOL_PRODUCAO,
    )

    (
        extrair_dados_origem
        >> dbt_deps
        >> validar_contratos
        >> write_dbt_audit
        >> audit_great_expectations
        >> publish_producao
        >> dbt_docs_generate
    )

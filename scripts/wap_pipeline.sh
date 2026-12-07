#!/usr/bin/env bash
# =============================================================================
# wap_pipeline.sh - executa o pipeline Write-Audit-Publish completo SEM Airflow.
# =============================================================================
# E a mesma sequencia de etapas da DAG fpa_wap_pipeline, util para:
#   * desenvolvimento local (docker compose run --rm fpa-cli ...)
#   * integracao continua (GitHub Actions)
#   * depuracao de uma etapa isolada (passe o nome da etapa como argumento)
#
# Uso:
#   scripts/wap_pipeline.sh                 # todas as etapas
#   scripts/wap_pipeline.sh write           # apenas uma etapa
#   RUN_ID=meu_run scripts/wap_pipeline.sh  # run_id explicito
#
# Etapas: dados -> deps -> contratos -> write -> audit -> publish -> semantica
#
# Variaveis de ambiente:
#   FPA_RAW_DIR        diretorio dos Parquet de origem   (padrao: ./data/raw)
#   FPA_WAREHOUSE_DIR  diretorio dos bancos DuckDB       (padrao: ./warehouse)
#   DBT_BIN, PYTHON_BIN, MF_BIN  executaveis (padrao: os do PATH)
# =============================================================================

set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export FPA_RAW_DIR="${FPA_RAW_DIR:-${RAIZ}/data/raw}"
export FPA_WAREHOUSE_DIR="${FPA_WAREHOUSE_DIR:-${RAIZ}/warehouse}"
DBT_BIN="${DBT_BIN:-dbt}"
PYTHON_BIN="${PYTHON_BIN:-python}"
MF_BIN="${MF_BIN:-mf}"
RUN_ID="${RUN_ID:-local__$(date +%Y%m%dT%H%M%S)}"
DBT_DIR="${RAIZ}/dbt_fpa"

mkdir -p "${FPA_WAREHOUSE_DIR}"

log() { printf '\n==> [%s] %s\n' "$(date +%H:%M:%S)" "$*"; }

etapa_dados() {
    log "DADOS: gerando extracoes sinteticas em ${FPA_RAW_DIR}"
    "${PYTHON_BIN}" "${RAIZ}/scripts/generate_data.py" --saida "${FPA_RAW_DIR}"
}

etapa_deps() {
    log "DEPS: instalando pacotes dbt"
    (cd "${DBT_DIR}" && "${DBT_BIN}" deps --quiet)
}

etapa_contratos() {
    log "CONTRATOS: dbt parse + verificacao ODCS x dbt"
    (cd "${DBT_DIR}" && "${DBT_BIN}" parse --target audit --quiet)
    "${PYTHON_BIN}" "${RAIZ}/scripts/check_odcs_contracts.py"
}

etapa_write() {
    log "WRITE: dbt build no banco de auditoria (fpa_audit.duckdb)"
    (cd "${DBT_DIR}" && "${DBT_BIN}" build --target audit)
}

etapa_audit() {
    log "AUDIT: Great Expectations + impressoes digitais (run_id=${RUN_ID})"
    "${PYTHON_BIN}" "${RAIZ}/quality/run_audit.py" --run-id "${RUN_ID}"
}

etapa_publish() {
    log "PUBLISH: copia transacional audit -> prod"
    (cd "${DBT_DIR}" && "${DBT_BIN}" run-operation wap_publicar --target prod --args "{run_id: '${RUN_ID}'}")
}

etapa_semantica() {
    log "SEMANTICA: validacao do Semantic Layer e consulta de exemplo em producao"
    # O MetricFlow le o target do profiles.yml; DBT_TARGET=prod aponta para producao.
    (cd "${DBT_DIR}" && export DBT_TARGET=prod \
        && "${DBT_BIN}" parse --quiet \
        && "${MF_BIN}" validate-configs --skip-dw \
        && "${MF_BIN}" query --saved-query dre_mensal --order -metric_time__month --limit 6)
}

ETAPAS=(dados deps contratos write audit publish semantica)
if [[ $# -gt 0 ]]; then
    ETAPAS=("$@")
fi

for etapa in "${ETAPAS[@]}"; do
    "etapa_${etapa}"
done
log "Pipeline concluido (run_id=${RUN_ID})."

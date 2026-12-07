# =============================================================================
# Atalhos do projeto FP&A
# =============================================================================
# Dentro do container (recomendado):
#     docker compose run --rm fpa-cli make wap
# Ou localmente, com o virtualenv de docker/requirements-dbt.txt ativado.
#
# No Windows sem `make`, use os comandos equivalentes de cada alvo (ver README).
# =============================================================================

SHELL := /bin/bash
.DEFAULT_GOAL := ajuda

DBT_DIR    := dbt_fpa
DBT        ?= $(or $(DBT_BIN),dbt)
MF         ?= $(or $(MF_BIN),mf)
PYTHON     ?= $(or $(PYTHON_BIN),python)
RUN_ID     ?= make__$(shell date +%Y%m%dT%H%M%S)

.PHONY: ajuda dados deps parse contratos build-dev write audit publish wap \
        semantica unit-tests docs freshness limpar subir derrubar cli logs

ajuda: ## Lista os alvos disponiveis
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

# ----------------------------------------------------------------------------
# Pipeline (dentro do container ou em virtualenv local)
# ----------------------------------------------------------------------------
dados: ## Gera os dados sinteticos de origem (Parquet)
	$(PYTHON) scripts/generate_data.py

deps: ## Instala os pacotes dbt
	cd $(DBT_DIR) && $(DBT) deps

parse: ## Gera o manifest (target audit)
	cd $(DBT_DIR) && $(DBT) parse --target audit

contratos: parse ## Verifica ODCS x contratos dbt
	$(PYTHON) scripts/check_odcs_contracts.py

build-dev: ## dbt build no ambiente de desenvolvimento
	cd $(DBT_DIR) && $(DBT) build --target dev

unit-tests: ## Somente os unit tests do dbt (requer modelos pais construidos)
	cd $(DBT_DIR) && $(DBT) test --select test_type:unit --target audit

write: ## WRITE: dbt build no banco de auditoria
	cd $(DBT_DIR) && $(DBT) build --target audit

audit: ## AUDIT: Great Expectations + impressoes digitais
	$(PYTHON) quality/run_audit.py --run-id $(RUN_ID)

publish: ## PUBLISH: copia transacional audit -> prod (usa a ultima auditoria aprovada)
	cd $(DBT_DIR) && $(DBT) run-operation wap_publicar --target prod

wap: ## Pipeline completo: dados, deps, contratos, write, audit, publish, semantica
	RUN_ID=$(RUN_ID) bash scripts/wap_pipeline.sh

semantica: ## Valida o Semantic Layer e roda uma consulta de exemplo em producao
	cd $(DBT_DIR) && DBT_TARGET=prod $(DBT) parse --quiet \
	  && DBT_TARGET=prod $(MF) validate-configs --skip-dw \
	  && DBT_TARGET=prod $(MF) query --saved-query dre_mensal --order -metric_time__month --limit 12

docs: ## Gera a documentacao do dbt (target/index.html)
	cd $(DBT_DIR) && $(DBT) docs generate --target audit

freshness: ## Verifica a atualidade das fontes
	cd $(DBT_DIR) && $(DBT) source freshness --target audit

limpar: ## Remove artefatos do dbt
	cd $(DBT_DIR) && $(DBT) clean

# ----------------------------------------------------------------------------
# Docker (rodar no host)
# ----------------------------------------------------------------------------
subir: ## Sobe o ambiente Airflow completo
	docker compose up -d --build

derrubar: ## Derruba o ambiente (mantem volumes)
	docker compose down

cli: ## Abre um shell no container utilitario
	docker compose run --rm fpa-cli bash

logs: ## Acompanha os logs do scheduler
	docker compose logs -f airflow-scheduler

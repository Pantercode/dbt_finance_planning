# =============================================================================
# Imagem unica do projeto: Airflow 3 + virtualenv isolado com dbt/DuckDB/
# MetricFlow/Great Expectations.
# =============================================================================
# Por que dois ambientes Python?
#   O Airflow fixa versoes de muitas bibliotecas (SQLAlchemy, pydantic,
#   protobuf...). dbt, MetricFlow e GX tambem. Instalar tudo junto costuma gerar
#   conflitos. A pratica recomendada (inclusive pelo Astronomer Cosmos) e manter
#   o dbt em um virtualenv separado e informar o caminho do executavel.
#
#   /home/airflow/.local  -> Airflow + Cosmos (requirements-airflow.txt)
#   /opt/dbt-venv         -> dbt, MetricFlow, GX, DuckDB (requirements-dbt.txt)
# =============================================================================

ARG AIRFLOW_IMAGE=apache/airflow:3.1.0-python3.12
FROM ${AIRFLOW_IMAGE}

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends make \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Diretorios do projeto. O warehouse vira um volume nomeado no compose; criar o
# diretorio aqui (com dono airflow) faz o volume herdar as permissoes corretas.
RUN mkdir -p /opt/dbt-venv /opt/fpa/warehouse /opt/fpa/project \
    && chown -R airflow:0 /opt/dbt-venv /opt/fpa

USER airflow

# 1) Virtualenv do dbt (camada mais pesada e menos volatil primeiro)
COPY --chown=airflow:0 docker/requirements-dbt.txt /tmp/requirements-dbt.txt
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

# 2) Dependencias do Airflow (fixando a versao do Airflow da imagem base)
COPY --chown=airflow:0 docker/requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt

# Caminhos usados pelas DAGs, pelo Makefile e pelo scripts/wap_pipeline.sh
ENV FPA_PROJECT_DIR=/opt/fpa/project \
    FPA_RAW_DIR=/opt/fpa/project/data/raw \
    FPA_WAREHOUSE_DIR=/opt/fpa/warehouse \
    DBT_BIN=/opt/dbt-venv/bin/dbt \
    MF_BIN=/opt/dbt-venv/bin/mf \
    PYTHON_BIN=/opt/dbt-venv/bin/python \
    DBT_PROFILES_DIR=/opt/fpa/project/dbt_fpa \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    GX_ANALYTICS_ENABLED=false

WORKDIR /opt/fpa/project

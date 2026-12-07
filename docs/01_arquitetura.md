# 01. Arquitetura

Este documento descreve os componentes do projeto, como os dados fluem entre eles,
os ambientes de execução e as principais decisões de desenho. As decisões estão
registradas com mais contexto nos ADRs em [docs/adr/](adr/).

## 1. Visão geral

O projeto é uma plataforma analítica de finanças de pequeno porte, mas com as mesmas
práticas de uma plataforma corporativa:

* **Armazenamento e processamento**: DuckDB, banco analítico embarcado (um arquivo por
  ambiente). Lê Parquet diretamente, sem etapa de carga.
* **Transformação**: dbt Core com o adaptador dbt-duckdb.
* **Qualidade**: testes de dados e unit tests do dbt, contratos de dados e Great
  Expectations.
* **Publicação controlada**: padrão Write-Audit-Publish (WAP).
* **Camada semântica**: dbt Semantic Layer com MetricFlow.
* **Orquestração**: Apache Airflow 3 com Astronomer Cosmos.
* **Empacotamento**: Docker e Docker Compose; CI no GitHub Actions.

## 2. Componentes

| Componente | Papel | Onde |
|---|---|---|
| Gerador de dados | Simula as extrações de quatro sistemas de origem | `scripts/generate_data.py` |
| Arquivos Parquet | Camada "raw" (landing zone) | `data/raw/` |
| Projeto dbt | Staging, intermediate, marts, reports, testes, métricas | `dbt_fpa/` |
| `fpa_audit.duckdb` | Banco onde o dbt escreve e onde a auditoria acontece | volume `fpa_warehouse` |
| `fpa_prod.duckdb` | Banco de produção, só recebe dados auditados | volume `fpa_warehouse` |
| `fpa_dev.duckdb` | Sandbox de desenvolvimento | volume `fpa_warehouse` |
| Auditoria | Great Expectations e impressões digitais | `quality/` |
| Contratos ODCS | Contratos de negócio, versionados | `contracts/odcs/` |
| DAGs | Orquestração | `airflow/dags/` |
| MetricFlow | Consulta das métricas em produção | CLI `mf`, DAG de relatórios |

## 3. Fluxo de dados

```mermaid
sequenceDiagram
    autonumber
    participant AF as Airflow
    participant RAW as Parquet (raw)
    participant AUD as fpa_audit.duckdb
    participant GX as run_audit.py (GX)
    participant PRD as fpa_prod.duckdb
    participant MF as MetricFlow

    AF->>RAW: extrair_dados_origem
    AF->>AF: dbt deps / dbt parse / check_odcs_contracts
    loop Cosmos: um nó dbt por task
        AF->>AUD: dbt build --select <nó> (modelo + testes)
    end
    AF->>GX: audit_great_expectations
    GX->>AUD: leitura (read_only), suítes GX, impressões digitais
    GX->>AUD: grava _wap.auditorias (APROVADO / REPROVADO)
    AF->>PRD: dbt run-operation wap_publicar
    PRD->>AUD: ATTACH read_only, confere impressões digitais
    PRD->>PRD: BEGIN; recria tabelas; COMMIT
    AF-->>AF: Asset fpa_prod_marts atualizado
    AF->>MF: DAG fpa_relatorios_semanticos
    MF->>PRD: mf query --saved-query ... --csv
```

## 4. Camadas do dbt

```mermaid
flowchart TB
    subgraph S["staging (views)"]
        s1[stg_erp__lancamentos]
        s2[stg_erp__plano_contas]
        s3[stg_erp__centros_custo]
        s4[stg_cob__clientes]
        s5[stg_cob__faturas]
        s6[stg_cob__recebimentos]
        s7[stg_plan__versoes]
        s8[stg_plan__valores]
        s9[stg_mkt__cambio]
    end
    subgraph I["intermediate"]
        i1[int_lancamentos_convertidos]
        i2[int_planejamento_mensal]
        i3[int_posicao_faturas_data_base]
        i4[int_saldo_contas_receber_razao]
    end
    subgraph M["marts (contratos)"]
        m1[fct_lancamentos_contabeis]
        m2[fct_dre_gerencial]
        m3[fct_planejamento]
        m4[fct_orcado_vs_realizado v1/v2]
        m5[fct_acuracia_forecast]
        m6[fct_aging_carteira]
        d1[dim_conta]
        d2[dim_centro_custo]
        d3[dim_cliente]
        d4[dim_versao_planejamento]
        d5[dim_calendario]
    end
    subgraph R["reports"]
        r1[rpt_dre_gerencial]
        r2[rpt_aging_resumo]
        r3[rpt_indicadores_cobranca]
        r4[rpt_acuracia_forecast]
    end
    s1 --> i1 --> m1 --> m2
    s9 --> i1
    s8 --> i2 --> m3
    s5 --> i3 --> m6
    s6 --> i3
    m1 --> i4
    m2 --> m4
    m3 --> m4
    m3 --> m5
    m2 --> r1
    m6 --> r2
    m6 --> r3
    m5 --> r4
```

O catálogo completo, com o grão de cada modelo, está em [03_modelagem.md](03_modelagem.md).

## 5. Ambientes (targets)

| Target | Arquivo | Quem escreve | Quem lê | Uso |
|---|---|---|---|---|
| `dev` | `fpa_dev.duckdb` | desenvolvedor | desenvolvedor, `dbt docs` | desenvolvimento e documentação |
| `audit` | `fpa_audit.duckdb` | `dbt build` (WRITE) | `run_audit.py`, macro de publicação | etapa WRITE e AUDIT |
| `prod` | `fpa_prod.duckdb` | somente a macro `wap_publicar` | MetricFlow, BI, relatórios | consumo |

Os três arquivos têm os mesmos nomes de schemas (`staging`, `marts`, `reports`...).
Isso é garantido pela macro `generate_schema_name`, e é o que permite à publicação
copiar tabela por tabela sem traduzir nomes.

## 6. Concorrência no DuckDB

O DuckDB permite **um processo escritor por arquivo** (ou vários leitores em modo
somente leitura). A arquitetura respeita isso de três formas:

1. **Um arquivo por ambiente**: a escrita no banco de auditoria nunca disputa o
   lock com leitores de produção.
2. **`max_active_tasks=1`** na DAG de WAP: as tasks do Cosmos escrevem no banco de
   auditoria uma de cada vez.
3. **Pool `duckdb_prod` com 1 slot**: a publicação e as consultas do MetricFlow em
   produção são serializadas entre DAGs.

No Docker, os arquivos DuckDB ficam em um **volume nomeado** (`fpa_warehouse`), e não
no bind mount do projeto: o lock de arquivo (fcntl) é mais confiável no sistema de
arquivos nativo do container do que em pastas compartilhadas com Windows ou macOS.

## 7. Imagem Docker

Uma única imagem (`docker/Dockerfile`) serve para todos os serviços:

* Base `apache/airflow:3.1.0-python3.12`.
* Airflow e Cosmos no ambiente Python padrão da imagem.
* dbt, DuckDB, MetricFlow e Great Expectations em um **virtualenv isolado**
  (`/opt/dbt-venv`), chamado pelos executáveis. Isso evita conflitos de dependências
  entre Airflow e dbt, prática recomendada pela documentação do Cosmos.

Serviços do `docker-compose.yml`:

| Serviço | Função |
|---|---|
| `postgres` | Banco de metadados do Airflow |
| `airflow-init` | Migração do banco, criação do pool, `dbt deps` e `dbt parse` |
| `airflow-apiserver` | Interface web e API (porta 8080) |
| `airflow-scheduler` | Agendamento e execução (LocalExecutor) |
| `airflow-dag-processor` | Leitura das DAGs (componente separado no Airflow 3) |
| `airflow-triggerer` | Tarefas adiadas (deferrable) |
| `fpa-cli` (perfil `cli`) | Shell e `make` para rodar o pipeline sem Airflow |
| `dbt-docs` (perfil `docs`) | Servidor da documentação do dbt (porta 8081) |

## 8. Decisões principais

| Decisão | Alternativa considerada | Motivo | ADR |
|---|---|---|---|
| DuckDB com um arquivo por ambiente | Postgres, schemas por ambiente | Zero infraestrutura, leitura direta de Parquet, isolamento físico para o WAP | [0001](adr/0001-duckdb-um-arquivo-por-ambiente.md) |
| Publicação por cópia transacional com impressão digital | Troca de arquivo, `dbt build` em prod | Atomicidade, garantia de que o publicado é o auditado | [0002](adr/0002-wap-com-impressao-digital.md) |
| GX sobre dataframes Pandas | Datasource SQL do GX | DuckDB não é um backend SQL oficialmente suportado pelo GX; Pandas é estável | [0003](adr/0003-great-expectations-com-pandas.md) |
| Convenção de sinais da DRE | Valores sempre positivos com flag de natureza | Subtotais por soma, variação positiva sempre favorável | [0004](adr/0004-convencao-de-sinais-da-dre.md) |
| Cosmos com `DBT_MANIFEST` e `TestBehavior.BUILD` | `dbt build` em uma única BashOperator | Observabilidade por modelo, reexecução parcial | [0005](adr/0005-cosmos-manifest-build.md) |

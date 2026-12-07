# dbt Finance Planning: FP&A com dbt, DuckDB, Airflow e Write-Audit-Publish

Projeto de engenharia de dados para **Planejamento Financeiro e Análise (FP&A)**,
**Crédito e Cobrança** e **comparação entre previsto e realizado**, construído com
dbt sobre DuckDB e orquestrado por Apache Airflow 3 em Docker.

O projeto entrega três produtos de dados de finanças:

| Produto | Pergunta de negócio | Modelos principais |
|---|---|---|
| **DRE gerencial** | Quanto a empresa faturou, gastou e lucrou em cada mês, por unidade de negócio e centro de custo? | `fct_dre_gerencial`, `rpt_dre_gerencial` |
| **Aging da carteira de cobrança** | Quanto temos a receber, há quanto tempo está vencido, quanto devemos provisionar e quão eficiente é a cobrança? | `fct_aging_carteira`, `rpt_aging_resumo`, `rpt_indicadores_cobranca` |
| **Previsto x realizado** | Estamos acima ou abaixo do orçamento e do forecast? Quão boas são as nossas previsões? | `fct_orcado_vs_realizado`, `fct_acuracia_forecast`, `rpt_acuracia_forecast` |

Ele também demonstra, em funcionamento e com testes, quatro práticas de
engenharia de dados que costumam aparecer em vagas, mas raramente em projetos de
portfólio:

| Prática | Como está implementada | Onde ver |
|---|---|---|
| **Data contracts** | Contratos dbt aplicados (`contract.enforced`) em todos os marts públicos, mais contratos de negócio no padrão **ODCS v3** verificados automaticamente contra o manifest | [docs/04_data_contracts.md](docs/04_data_contracts.md) |
| **Semantic layer (MetricFlow)** | 6 semantic models, 26 métricas (simples, derivadas, razão, cumulativas YTD, offset YoY, semi-aditivas para saldos) e 4 saved queries | [docs/06_semantic_layer.md](docs/06_semantic_layer.md) |
| **Great Expectations** | GX Core 1.x com 5 suítes declarativas em YAML, severidade crítica ou alerta, executadas sobre o banco de auditoria | [docs/08_qualidade_great_expectations.md](docs/08_qualidade_great_expectations.md) |
| **Write-Audit-Publish** | Bancos DuckDB separados para auditoria e produção, auditoria com impressão digital das tabelas e publicação atômica em uma única transação | [docs/05_write_audit_publish.md](docs/05_write_audit_publish.md) |

Os dados são **sintéticos** (empresa fictícia "Aurora Distribuidora S.A."), gerados
por [scripts/generate_data.py](scripts/generate_data.py) para que as conciliações
contábeis fechem de verdade. O gerador tem duas camadas:

* **Cenário** (o que acontece com o negócio: crescimento, sazonalidade, choques de
  vendas e custo, piora de crédito, metas do orçamento e carteira de clientes). Por
  padrão é usado um **cenário embutido e determinístico**, o mesmo do Airflow, do
  `make wap` e do CI. Opcionalmente, o **Google Gemini** (`--gemini`) cria um cenário
  novo e coerente, que passa pela mesma validação de faixas.
* **Motor** (como o cenário vira dado contábil): sempre determinístico e controlado
  pela semente. O Gemini **nunca** gera lançamentos diretamente, então os testes de
  conciliação continuam passando com qualquer cenário.

Ver [docs/10_dados_sinteticos.md](docs/10_dados_sinteticos.md).

---

## Sumário

1. [Arquitetura em uma página](#arquitetura-em-uma-página)
2. [Como executar](#como-executar)
3. [Estrutura do repositório](#estrutura-do-repositório)
4. [Números do projeto](#números-do-projeto)
5. [O que observar nos resultados](#o-que-observar-nos-resultados)
6. [Versões utilizadas](#versões-utilizadas)
7. [Documentação detalhada](#documentação-detalhada)

---

## Arquitetura em uma página

```mermaid
flowchart LR
    subgraph Origens["Origens (Parquet)"]
        ERP["ERP contábil<br/>razão, plano de contas,<br/>centros de custo"]
        COB["Cobrança<br/>clientes, faturas,<br/>recebimentos"]
        PLAN["Planejamento<br/>orçamento e forecasts"]
        MKT["Mercado<br/>câmbio PTAX"]
    end

    subgraph Audit["fpa_audit.duckdb (WRITE + AUDIT)"]
        STG["staging<br/>views"]
        INT["intermediate<br/>regras de negócio"]
        MARTS["marts<br/>contratos aplicados"]
        RPT["reports<br/>DRE, aging, KPIs"]
    end

    subgraph Gate["Portão de qualidade"]
        DBTT["testes dbt<br/>+ unit tests"]
        GX["Great Expectations<br/>5 suítes"]
        FP["impressão digital<br/>das tabelas"]
    end

    subgraph Prod["fpa_prod.duckdb (PUBLISH)"]
        PMARTS["marts + reports<br/>publicados"]
        SL["Semantic Layer<br/>MetricFlow"]
    end

    ERP --> STG
    COB --> STG
    PLAN --> STG
    MKT --> STG
    STG --> INT --> MARTS --> RPT
    MARTS --> DBTT
    RPT --> GX
    DBTT --> FP
    GX --> FP
    FP -->|"wap_publicar<br/>transação única"| PMARTS
    PMARTS --> SL
    SL -->|"saved queries"| CSV["exports/*.csv"]
```

Orquestração (Airflow 3 + Astronomer Cosmos):

```mermaid
flowchart LR
    A[extrair_dados_origem] --> B[dbt_deps] --> C[validar_contratos]
    C --> D["write_dbt_audit<br/>(Cosmos: 1 task por nó dbt)"]
    D --> E[audit_great_expectations] --> F[publish_producao] --> G[dbt_docs_generate]
    F -. "Asset fpa_prod_marts" .-> H["DAG fpa_relatorios_semanticos<br/>(MetricFlow -> CSV)"]
```

Detalhes em [docs/01_arquitetura.md](docs/01_arquitetura.md).

---

## Como executar

### Opção A: ambiente completo com Airflow (Docker)

Pré-requisitos: Docker Desktop (ou Docker Engine) com Compose v2 e cerca de 6 GB de memória livre.

```bash
# 1. (opcional) variáveis de ambiente
cp .env.example .env

# 2. subir o ambiente (o primeiro build leva alguns minutos)
docker compose up -d --build

# 3. abrir o Airflow
#    http://localhost:8080   (modo desenvolvimento, sem login)
```

No Airflow:

1. Ative a DAG `fpa_relatorios_semanticos` (ela espera o Asset de produção).
2. Ative e dispare a DAG `fpa_wap_pipeline`.
3. Acompanhe o TaskGroup `write_dbt_audit`: cada seed, modelo e snapshot do dbt é uma task.
4. Ao final, os CSVs do Semantic Layer aparecem em `exports/`.

Documentação do dbt (linhagem, colunas, contratos, métricas):

```bash
docker compose --profile docs up -d dbt-docs
# http://localhost:8081
```

### Opção B: pipeline completo sem Airflow (container utilitário)

```bash
docker compose build
docker compose run --rm fpa-cli make wap
```

`make wap` executa, em ordem: geração de dados, `dbt deps`, verificação de
contratos, WRITE (`dbt build` no banco de auditoria), AUDIT (Great Expectations),
PUBLISH (macro `wap_publicar`) e uma consulta ao Semantic Layer em produção.

Etapas isoladas:

```bash
docker compose run --rm fpa-cli make write
docker compose run --rm fpa-cli make audit
docker compose run --rm fpa-cli make publish
docker compose run --rm fpa-cli make semantica
docker compose run --rm fpa-cli make ajuda      # lista todos os alvos
```

### Opção C: localmente com Python 3.12

```bash
python3.12 -m venv .venv
source .venv/bin/activate                # Windows: .venv\Scripts\activate
pip install -r docker/requirements-dbt.txt
bash scripts/wap_pipeline.sh
```

> Python 3.13 e 3.14 ainda não são suportados por todas as dependências do dbt.
> Use 3.12 (é a versão da imagem Docker e do CI).

### Gerando um cenário com o Google Gemini (opcional)

Sem configuração nenhuma, o pipeline usa o cenário padrão. Para um cenário novo,
defina `GEMINI_API_KEY` no `.env` (e, se quiser, `GEMINI_MODEL`, uma lista de
modelos separada por vírgulas tentados em ordem) e gere os dados:

```bash
python scripts/generate_data.py --gemini
python scripts/generate_data.py --gemini --instrucao "crise de crédito no varejo a partir de 2025-09"
python scripts/generate_data.py --cenario data/raw/_cenario.json   # reproduz uma execução

# depois, rode as etapas sem regerar os dados
make deps contratos write audit publish semantica
```

* `make wap` e a DAG `fpa_wap_pipeline` regeram os dados com o cenário padrão
  e sobrescrevem o cenário do Gemini. Por isso, use as etapas isoladas acima.
* O cenário usado é sempre gravado em `<saida>/_cenario.json`, para reprodução.
* Se o Gemini não responder, o gerador avisa e volta ao cenário padrão; use
  `--exigir-gemini` para falhar em vez disso.
* Com um cenário diferente, os números e a história descritos em
  [O que observar nos resultados](#o-que-observar-nos-resultados) mudam, e os
  alertas do Great Expectations podem ser outros.

### Consultando os resultados

```bash
docker compose run --rm fpa-cli bash
cd dbt_fpa

# Semantic Layer (sempre aponte para produção)
export DBT_TARGET=prod
mf query --metrics receita_liquida,ebitda,margem_ebitda --group-by metric_time__quarter
mf query --metrics carteira_total,inadimplencia --group-by metric_time__month,cliente__rating_credito \
         --order -metric_time__month --limit 10
mf query --saved-query ebitda_previsto_vs_realizado

# SQL direto no DuckDB de produção
/opt/dbt-venv/bin/python -c "import duckdb; print(duckdb.connect('/opt/fpa/warehouse/fpa_prod.duckdb', read_only=True).sql(\"select * from reports.rpt_dre_gerencial where cenario='REALIZADO' and mes_referencia='2026-11-01' order by ordem\"))"
```

---

## Estrutura do repositório

```text
.
├── airflow/dags/                     DAGs do Airflow 3
│   ├── fpa_config.py                 caminhos, Asset de produção, ambiente
│   ├── fpa_wap_pipeline.py           pipeline Write-Audit-Publish (Cosmos)
│   └── fpa_relatorios_semanticos.py  exports do Semantic Layer (disparada por Asset)
├── contracts/odcs/                   data contracts de negócio (ODCS v3)
├── dbt_fpa/                          projeto dbt
│   ├── dbt_project.yml               configuração, vars, hooks
│   ├── profiles.yml                  targets dev / audit / prod (DuckDB)
│   ├── macros/                       convenções financeiras, WAP, schema
│   ├── models/
│   │   ├── staging/                  1:1 com as origens (views)
│   │   ├── intermediate/             regras de negócio reutilizáveis
│   │   ├── marts/                    fatos e dimensões com contrato
│   │   │   ├── financeiro/           razão, DRE, contas, centros de custo
│   │   │   ├── cobranca/             clientes, aging
│   │   │   ├── planejamento/         orçamento, forecast, previsto x realizado
│   │   │   ├── comum/                calendário
│   │   │   └── semantica/            time spine, semantic models, métricas
│   │   ├── reports/                  DRE formatada, aging resumido, KPIs
│   │   ├── _unit_tests.yml           unit tests do dbt
│   │   └── _exposures.yml            consumidores (dashboards, comitês)
│   ├── seeds/                        estrutura da DRE, de-para, política de PDD
│   ├── snapshots/                    SCD2 do rating de crédito
│   └── tests/                        testes singulares e genéricos
├── quality/
│   ├── run_audit.py                  etapa AUDIT (GX + impressão digital)
│   └── expectativas/                 suítes do Great Expectations (YAML)
├── scripts/
│   ├── generate_data.py              gerador de dados sintéticos coerentes
│   ├── check_odcs_contracts.py       ODCS x contratos dbt
│   └── wap_pipeline.sh               pipeline completo sem Airflow
├── docker/                           Dockerfile e requirements
├── docker-compose.yml                Airflow 3 + Postgres + CLI + dbt docs
├── Makefile                          atalhos
├── .github/workflows/ci.yml          CI: pipeline WAP completo em cada PR
└── docs/                             documentação detalhada e ADRs
```

---

## Números do projeto

Medidos em uma execução completa (`make wap`):

| Item | Quantidade |
|---|---|
| Fontes (tabelas Parquet) | 9 |
| Modelos dbt | 30 (10 staging, 4 intermediate, 12 marts, 4 reports) |
| Modelos com contrato aplicado | 11 |
| Testes de dados dbt | 105 |
| Unit tests dbt | 4 |
| Seeds de parametrização | 4 |
| Snapshot (SCD2) | 1 |
| Semantic models / métricas / saved queries | 6 / 26 / 4 |
| Suítes Great Expectations / expectativas | 5 / 31 |
| Contratos ODCS | 3 |
| Linhas no razão contábil | ~57 mil |
| Fotografias de títulos no aging | ~31 mil |

---

## O que observar nos resultados

Os dados sintéticos contam uma história coerente, para que as análises façam sentido:

* **2024 e 2025**: crescimento de cerca de 1,2% ao mês e margem EBITDA na faixa de 7% a 8%.
* **A partir de abril de 2026**: desaceleração de vendas (-8%) e pressão no CMV. O
  EBITDA de 2026 cai, o atingimento do orçamento piora e o forecast de março de 2026
  mostra o maior erro (WAPE) e viés, porque ainda não capturava a desaceleração.
* **A partir de março de 2026**: piora de pagamento dos clientes de rating C, D e sem
  rating. A inadimplência, a PDD requerida e o DSO sobem, e o CEI cai.
* A auditoria do Great Expectations **aprova** a publicação, mas registra
  **alertas** de atingimento de receita fora da faixa de 85% a 115% e de CEI
  abaixo de 50%. É o comportamento desejado: números que exigem comentário
  gerencial, mas que não indicam erro de dados.

---

## Versões utilizadas

Validadas em conjunto em dezembro de 2026 (Python 3.12):

| Componente | Versão |
|---|---|
| dbt-core | 1.12.8 |
| dbt-duckdb | 1.11.1 |
| DuckDB | 2.0.1 |
| dbt-metricflow / metricflow | 0.16.0 / 0.214.0 |
| Great Expectations (GX Core) | 1.25.0 |
| Apache Airflow | 3.1.0 |
| astronomer-cosmos | 1.14+ |
| dbt_utils | 1.3+ |

---

## Documentação detalhada

| Documento | Conteúdo |
|---|---|
| [01 Arquitetura](docs/01_arquitetura.md) | Componentes, fluxo de dados, ambientes, decisões |
| [02 Domínio de FP&A](docs/02_dominio_fpa.md) | DRE gerencial, aging, PDD, previsto x realizado, fórmulas dos indicadores |
| [03 Modelagem](docs/03_modelagem.md) | Camadas, catálogo de modelos com grão, convenções |
| [04 Data contracts](docs/04_data_contracts.md) | Contratos dbt, ODCS, versionamento de modelos |
| [05 Write-Audit-Publish](docs/05_write_audit_publish.md) | Como o portão de qualidade funciona e como testá-lo |
| [06 Semantic layer](docs/06_semantic_layer.md) | Semantic models, métricas e consultas com MetricFlow |
| [07 Orquestração](docs/07_orquestracao_airflow.md) | DAGs, Cosmos, Assets, pools e concorrência no DuckDB |
| [08 Great Expectations](docs/08_qualidade_great_expectations.md) | Estratégia de testes em camadas e suítes GX |
| [09 Runbook](docs/09_operacao_runbook.md) | Operação, falhas comuns e como resolver |
| [10 Dados sintéticos](docs/10_dados_sinteticos.md) | Como os dados são gerados e por que as conciliações fecham |
| [ADRs](docs/adr/) | Registro das decisões de arquitetura |

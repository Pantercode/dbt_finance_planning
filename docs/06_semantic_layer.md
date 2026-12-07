# 06. Semantic layer com MetricFlow

## 1. Por que uma camada semântica

Sem camada semântica, cada painel, planilha ou script recalcula "EBITDA" do seu jeito
(inclui perdas com crédito? usa competência ou caixa?), e os números divergem nas
reuniões. Com o dbt Semantic Layer, cada métrica é **definida uma vez em YAML**,
versionada com o código e consultada por todos via MetricFlow, que gera o SQL
correto (inclusive joins e granularidade de tempo).

Desde outubro de 2025 o MetricFlow é distribuído sob licença Apache 2.0 e tem
renderizador nativo para DuckDB, por isso funciona localmente com o `mf` CLI
(pacote `dbt-metricflow`).

## 2. Arquivos

| Arquivo | Conteúdo |
|---|---|
| `models/marts/semantica/metricflow_time_spine.sql` | time spine diário (exigido) |
| `models/marts/comum/_comum.yml` | configuração `time_spine` do modelo |
| `models/marts/semantica/_semantic_models.yml` | 6 semantic models |
| `models/marts/semantica/_metrics.yml` | 26 métricas |
| `models/marts/semantica/_saved_queries.yml` | 4 saved queries |

## 3. Semantic models

| Semantic model | Modelo dbt | Entidade primária | Medidas |
|---|---|---|---|
| `dre` | `fct_dre_gerencial` | `dre_item` | `valor_dre` |
| `orcado_vs_realizado` | `fct_orcado_vs_realizado` (v2) | `ovr` | `valor_realizado_comparavel`, `valor_orcado`, `valor_forecast` |
| `aging` | `fct_aging_carteira` | `aging_item` | `saldo_carteira`, `saldo_vencido`, `saldo_vencido_90`, `pdd_requerida_medida`, `titulos_em_aberto` |
| `contas` | `dim_conta` | `conta` | - |
| `centros_custo` | `dim_centro_custo` | `centro_custo` | - |
| `clientes` | `dim_cliente` | `cliente` | - |

As **entidades estrangeiras** (`conta`, `centro_custo`, `cliente`) permitem que o
MetricFlow faça os joins sozinho. Por exemplo, agrupar `carteira_total` por
`cliente__rating_credito` gera o join entre `fct_aging_carteira` e `dim_cliente`.

### 3.1 Medidas semi-aditivas

Saldos não podem ser somados ao longo do tempo: somar a carteira de janeiro com a de
fevereiro não tem significado. As medidas do aging usam:

```yaml
non_additive_dimension:
  name: data_base
  window_choice: max
```

Ao consultar por trimestre, o MetricFlow usa apenas a **última data-base** do
trimestre, que é a leitura correta de um saldo.

## 4. Métricas

| Métrica | Tipo | Definição |
|---|---|---|
| `receita_bruta` | simple | `valor_dre` filtrado em RECEITA_BRUTA |
| `receita_liquida` | simple | RECEITA_BRUTA + DEDUCOES |
| `lucro_bruto` | simple | + CUSTOS |
| `ebitda` | simple | + despesas comerciais, administrativas e perdas com crédito |
| `despesas_operacionais` | simple | despesas comerciais e administrativas |
| `lucro_liquido` | simple | todas as linhas |
| `margem_bruta`, `margem_ebitda`, `margem_liquida` | derived | métrica / receita líquida |
| `receita_liquida_acumulada_ano`, `ebitda_acumulado_ano` | cumulative | `grain_to_date: year` (YTD) |
| `crescimento_receita_liquida_yoy` | derived com `offset_window: 1 year` | variação contra o mesmo período do ano anterior |
| `ebitda_orcado`, `ebitda_forecast`, `ebitda_realizado_comparavel` | simple | medidas do previsto x realizado |
| `variacao_ebitda_vs_orcado` | derived | realizado - orçado, apenas meses fechados |
| `atingimento_ebitda_orcado` | ratio | realizado / orçado, apenas meses fechados |
| `receita_liquida_orcada`, `receita_liquida_forecast` | simple | previsto de receita |
| `carteira_total`, `carteira_vencida`, `vencido_90` | simple (semi-aditiva) | saldos |
| `inadimplencia` | ratio | vencido / total |
| `inadimplencia_90` | derived | vencido 90 / total |
| `pdd_requerida` | simple (semi-aditiva) | soma da PDD |
| `qtd_titulos_em_aberto` | simple (semi-aditiva) | títulos distintos |

Todas as métricas de DRE partem da **mesma medida** (`valor_dre`) com filtros por
linha. É impossível "EBITDA" significar coisas diferentes em consultas diferentes.

## 5. Consultando

O MetricFlow lê o target do `profiles.yml`. Para consultar produção:

```bash
cd dbt_fpa
export DBT_TARGET=prod
dbt parse                       # gera target/semantic_manifest.json
mf validate-configs             # valida semantic models e métricas
mf list metrics                 # lista as métricas
mf list dimensions --metrics ebitda
```

Exemplos:

```bash
# DRE trimestral com margens
mf query --metrics receita_liquida,ebitda,margem_ebitda,lucro_liquido \
         --group-by metric_time__quarter --order metric_time__quarter

# EBITDA por unidade de negócio em 2026
mf query --metrics ebitda --group-by metric_time__month,centro_custo__unidade_negocio_nome \
         --where "{{ TimeDimension('metric_time', 'month') }} >= '2026-01-01'"

# Receita acumulada no ano e crescimento contra o ano anterior
mf query --metrics receita_liquida_acumulada_ano,crescimento_receita_liquida_yoy \
         --group-by metric_time__month --order -metric_time__month --limit 12

# Previsto x realizado
mf query --saved-query ebitda_previsto_vs_realizado

# Inadimplência por rating (saldo semi-aditivo + join com dim_cliente)
mf query --metrics carteira_total,inadimplencia --group-by metric_time__quarter,cliente__rating_credito

# Ver o SQL gerado, sem executar
mf query --metrics margem_ebitda --group-by metric_time__month --explain
```

## 6. Saved queries e exports

Saved queries são consultas padronizadas, versionadas com as métricas:

| Saved query | Métricas | Agrupamento |
|---|---|---|
| `dre_mensal` | receita líquida, lucro bruto, EBITDA, lucro líquido, margens | mês |
| `ebitda_previsto_vs_realizado` | realizado, orçado, forecast, variação, atingimento | mês |
| `aging_por_faixa` | carteira, PDD, títulos | mês x faixa |
| `inadimplencia_por_rating` | carteira, vencido, inadimplência | mês x rating |

A DAG `fpa_relatorios_semanticos` executa todas depois de cada publicação e grava
`exports/<saved_query>.csv`.

## 7. Avisos conhecidos

O `dbt parse` emite dois avisos informativos:

```text
Metric 'receita_liquida_acumulada_ano' was included in the OSI document, but its
cumulative window and grain semantics cannot be represented.
```

Eles se referem à exportação para o formato OSI (Open Semantic Interchange), que
ainda não representa métricas cumulativas. Não afetam o MetricFlow: as métricas
funcionam normalmente com `mf query`.

# 03. Modelagem no dbt

## 1. Princípios

1. **Uma responsabilidade por camada.** Staging limpa e tipa; intermediate aplica
   regra de negócio; marts expõem fatos e dimensões estáveis; reports formatam para
   consumo.
2. **Grão explícito.** Todo modelo declara o grão no cabeçalho do SQL e tem teste de
   unicidade nesse grão.
3. **Contrato em tudo que é público.** Modelos com `access: public` têm contrato
   aplicado (nomes, tipos e constraints).
4. **Regras em um só lugar.** Convenção de sinais, arredondamento monetário e
   divisão segura são macros (`macros/financeiro.sql`).
5. **Parametrização como dado.** Estrutura da DRE, de-para de contas e política de PDD
   são seeds versionados, não `CASE WHEN` no SQL.
6. **Conciliar sempre.** Cada produto tem pelo menos um teste que o reconcilia com
   outra fonte de verdade.

## 2. Camadas e materializações

| Camada | Schema | Materialização | Acesso | Testes típicos |
|---|---|---|---|---|
| staging | `staging` | view | protected | unicidade, nulos, domínios, relacionamentos |
| intermediate | `intermediate` | ephemeral (ou table/view quando reutilizado) | protected | cobertos nos marts |
| marts | `marts` | table (fato de lançamentos: incremental) | public | contrato, unicidade do grão, conciliações |
| reports | `reports` | table | public | unicidade, conciliações com os marts |
| seeds | `seeds` | seed | - | unicidade, relacionamentos, faixas |
| snapshots | `snapshots` | snapshot (SCD2) | - | not_null da chave |

## 3. Convenções de nomes

| Prefixo | Significado | Exemplo |
|---|---|---|
| `stg_<sistema>__<entidade>` | staging de uma tabela de origem | `stg_cob__faturas` |
| `int_<descricao>` | regra de negócio intermediária | `int_posicao_faturas_data_base` |
| `fct_<processo>` | fato (eventos ou fotografias) | `fct_aging_carteira` |
| `dim_<entidade>` | dimensão | `dim_cliente` |
| `rpt_<relatorio>` | tabela de relatório | `rpt_dre_gerencial` |
| `<x>_sk` | chave substituta (hash) | `dre_sk` |
| `<x>_id` | chave natural | `conta_id` |
| `<x>_brl` | valor monetário em reais, `decimal(18,2)` | `valor_brl` |
| `<x>_pct` | percentual em fração (0,25 = 25%), `double` | `analise_vertical_pct` |
| `is_<x>` | booleano | `is_vencido` |
| `qtd_<x>` | contagem | `qtd_lancamentos` |

## 4. Catálogo de modelos

### 4.1 Staging

| Modelo | Grão | Tratamentos |
|---|---|---|
| `stg_erp__plano_contas` | conta | código compacto, flag de conta de resultado |
| `stg_erp__centros_custo` | centro de custo | padronização de caixa |
| `stg_erp__lancamentos` | linha de lançamento | flag `is_cancelado`, linhagem (arquivo, partição) |
| `stg_cob__clientes` | cliente | espaços na razão social, UF maiúscula, rating ausente = `NR` |
| `stg_cob__faturas` | fatura | deduplicação por `_extraido_em` mais recente (`QUALIFY`) |
| `stg_cob__recebimentos` | recebimento | tipagem |
| `stg_plan__versoes` | versão | tipagem |
| `stg_plan__valores` | versão x mês x conta x centro de custo | tipagem |
| `stg_mkt__cambio` | moeda x data | tipagem |

### 4.2 Intermediate

| Modelo | Grão | Regra |
|---|---|---|
| `int_lancamentos_convertidos` | linha de lançamento válida | remove cancelados, `ASOF JOIN` de câmbio, sinais |
| `int_planejamento_mensal` | versão x mês x conta x centro de custo | só aprovadas, de-para de conta, sinal da DRE |
| `int_posicao_faturas_data_base` | data-base x fatura em aberto | reconstrução histórica da carteira |
| `int_saldo_contas_receber_razao` | data-base | saldo contábil da conta 1.1.02 (apoio à conciliação) |

### 4.3 Marts

| Modelo | Grão | Destaques |
|---|---|---|
| `dim_calendario` | dia | base do time spine |
| `dim_conta` | conta | linha da DRE via seed |
| `dim_centro_custo` | centro de custo | unidade de negócio |
| `dim_cliente` | cliente | região derivada da UF |
| `dim_versao_planejamento` | versão aprovada | `is_forecast_vigente` |
| `fct_lancamentos_contabeis` | linha de lançamento | **incremental** (delete+insert, lookback) |
| `fct_dre_gerencial` | mês x conta x centro de custo | concilia com o razão |
| `fct_planejamento` | versão x mês x conta x centro de custo | orçamento e forecasts |
| `fct_orcado_vs_realizado` (v1, v2) | mês x conta x centro de custo | **modelo versionado** |
| `fct_acuracia_forecast` | versão x mês x linha da DRE | erro de previsão por horizonte |
| `fct_aging_carteira` | data-base x fatura | faixa, PDD, concilia com o razão |
| `metricflow_time_spine` | dia | exigido pelo MetricFlow |

### 4.4 Reports

| Modelo | Grão | Conteúdo |
|---|---|---|
| `rpt_dre_gerencial` | cenário x mês x linha da DRE | subtotais, YTD, AV, AH |
| `rpt_aging_resumo` | data-base x faixa | grade densa com PDD e participação |
| `rpt_indicadores_cobranca` | data-base | inadimplência, PDD, DSO, CEI |
| `rpt_acuracia_forecast` | versão x linha da DRE | WAPE, MAPE, viés |

## 5. Modelo incremental

`fct_lancamentos_contabeis` é incremental com estratégia `delete+insert` pela chave
`lancamento_linha_id`:

```sql
{% if is_incremental() %}
where carregado_em > (
    select coalesce(max(carregado_em), timestamp '1900-01-01')
           - to_days({{ var('lookback_dias_incremental') }})
    from {{ this }}
)
{% endif %}
```

* **Lookback** (padrão 3 dias): reprocessa uma janela para absorver dados que chegam
  atrasados.
* **Idempotência**: `delete+insert` pela chave substitui as linhas da janela; rodar
  duas vezes não duplica.
* **Reprocessamento total**: `dbt build --full-refresh --select fct_lancamentos_contabeis`.
* `on_schema_change: append_new_columns`: novas colunas na origem são adicionadas
  sem recriar a tabela (o contrato continua valendo para as colunas declaradas).

## 6. Snapshot

`snap_clientes_credito` registra o histórico (SCD tipo 2) de rating, limite e prazo
dos clientes com a estratégia `check`. Permite responder "qual era o rating do
cliente quando a fatura foi emitida?". A configuração está em YAML
(`snapshots/snap_clientes_credito.yml`), formato disponível a partir do dbt 1.9.

## 7. Testes

| Tipo | Quantidade | Exemplos |
|---|---|---|
| Genéricos nativos | maioria | `unique`, `not_null`, `accepted_values`, `relationships` |
| dbt_utils | vários | `unique_combination_of_columns`, `expression_is_true`, `accepted_range` |
| Genéricos próprios | 2 | `soma_zero_por_grupo` (partidas dobradas), `conciliacao_entre_modelos` |
| Singulares | 3 | forecast x realizado, lucro líquido x soma de contas, câmbio |
| Unit tests | 4 | aging e PDD, agregação da DRE, favorabilidade, subtotais |

Conciliações (testes que impedem a publicação de números que não fecham):

| Teste | Garante que |
|---|---|
| `assert_partidas_dobradas_balanceadas` | todo lançamento tem débito = crédito |
| `assert_dre_concilia_com_razao` | DRE = razão, por mês e conta |
| `assert_aging_concilia_com_contas_a_receber` | carteira = saldo contábil da conta 1.1.02, em toda data-base |
| `assert_aging_resumo_concilia_com_detalhe` | aging resumido = aging detalhado |
| `assert_rpt_dre_lucro_liquido_igual_soma_contas` | subtotal final da DRE = soma de todas as contas |
| `assert_forecast_meses_fechados_iguais_ao_realizado` | meses realizados do forecast = razão |

## 8. Unit tests

Unit tests verificam a lógica do SQL com entradas mínimas e controladas
(`models/_unit_tests.yml`). Rodam automaticamente no `dbt build` antes de
materializar o modelo e podem ser executados isoladamente:

```bash
dbt test --select test_type:unit --target audit
```

| Unit test | Modelo | Verifica |
|---|---|---|
| `test_aging_classifica_faixas_e_calcula_pdd` | `fct_aging_carteira` | faixa por dias de atraso e PDD |
| `test_dre_agrega_por_mes_conta_e_ignora_patrimoniais` | `fct_dre_gerencial` | agregação e exclusão de contas de balanço |
| `test_orcado_vs_realizado_variacao_e_favorabilidade` | `fct_orcado_vs_realizado` v2 | receita acima e despesa abaixo são favoráveis; mês aberto sem variação |
| `test_rpt_dre_calcula_subtotais_pela_composicao` | `rpt_dre_gerencial` | subtotal pela composição e análise vertical |

## 9. Hooks e observabilidade

O hook `on-run-end` (macro `registrar_execucao_dbt`) grava cada execução do dbt em
`_wap.dbt_execucoes` no banco do target: comando, target, sucesso, erros, falhas,
alertas e ignorados. A etapa AUDIT usa essa tabela para confirmar que a última
execução no banco de auditoria terminou sem falhas.

```sql
select * from _wap.dbt_execucoes order by executado_em desc limit 10;
```

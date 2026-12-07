# 02. Domínio de FP&A, Crédito e Cobrança

Este documento explica o significado de negócio de cada produto de dados, as regras
aplicadas e as fórmulas de todos os indicadores. Ele é escrito para quem conhece
dados mas não necessariamente finanças, e para quem conhece finanças mas quer
entender como cada número é calculado.

## 1. A empresa fictícia

A **Aurora Distribuidora S.A.** é uma distribuidora brasileira com três unidades de
negócio:

| Unidade | Código | Centros de custo |
|---|---|---|
| Distribuição | `UN-DIST` | Comercial Sudeste (CC-100), Comercial Sul e Nordeste (CC-110), Logística (CC-120), Marketing (CC-400) |
| Serviços | `UN-SERV` | Serviços Técnicos (CC-200) |
| Corporativo | `UN-CORP` | Administrativo (CC-300), Tecnologia (CC-310), Financeiro (CC-320) |

Sistemas de origem:

| Sistema | Tabelas | Observações |
|---|---|---|
| ERP contábil | plano de contas, centros de custo, lançamentos | razão em partidas dobradas, particionado por mês de carga |
| Cobrança | clientes, faturas, recebimentos | títulos a receber, pagamentos e baixas por perda |
| Planejamento | versões, valores | orçamento anual e forecasts trimestrais |
| Mercado | câmbio | cotação diária USD/BRL (licenças de software em dólar) |

## 2. DRE gerencial

### 2.1 O que é

A Demonstração do Resultado do Exercício (DRE) mostra como a receita se transforma
em lucro. A versão **gerencial** usa a estrutura que a diretoria acompanha (por
exemplo, separa perdas com crédito e mostra EBITDA), que não precisa ser igual à
DRE societária.

### 2.2 Estrutura

Definida no seed `estrutura_dre.csv`; a composição dos subtotais está em
`composicao_dre.csv`:

| Ordem | Linha | Tipo | Composição |
|---|---|---|---|
| 10 | Receita Bruta | analítica | contas 3.1.x |
| 20 | (-) Deduções da Receita | analítica | 3.2.x (impostos sobre vendas, devoluções) |
| 30 | **Receita Líquida** | subtotal | 10 + 20 |
| 40 | (-) Custos | analítica | 4.1.x (CMV, custo dos serviços) |
| 50 | **Lucro Bruto** | subtotal | 30 + 40 |
| 60 | (-) Despesas Comerciais | analítica | 5.1.x |
| 70 | (-) Despesas Administrativas | analítica | 5.2.01 a 5.2.04 |
| 75 | (-) Perdas com Créditos | analítica | 5.2.05 |
| 80 | **EBITDA** | subtotal | 50 + 60 + 70 + 75 |
| 90 | (-) Depreciação e Amortização | analítica | 5.3.x |
| 100 | **EBIT** | subtotal | 80 + 90 |
| 110 | (+/-) Resultado Financeiro | analítica | 6.x |
| 120 | **LAIR** | subtotal | 100 + 110 |
| 130 | (-) IRPJ e CSLL | analítica | 7.1.x |
| 140 | **Lucro Líquido** | subtotal | 120 + 130 |

### 2.3 De-para de contas

Cada conta contábil de resultado é associada a uma linha da DRE pelo seed
`de_para_conta_dre.csv`. Ele é mantido pelo time de FP&A no próprio repositório, o
que dá rastreabilidade (toda mudança passa por pull request) e testabilidade:

* O teste `assert_contas_resultado_mapeadas_na_dre` falha se uma conta de resultado
  nova aparecer no ERP sem mapeamento.
* O teste `assert_rpt_dre_lucro_liquido_igual_soma_contas` falha se a composição dos
  subtotais deixar alguma linha de fora.

### 2.4 Convenção de sinais

Todos os valores de DRE (realizado, orçado e forecast) usam a mesma convenção:

* **Receitas: positivas.** **Custos e despesas: negativos.**
* Realizado: `crédito - débito` de cada lançamento (macro `valor_dre`).
* Planejamento: o sistema exporta valores "naturais" (sempre positivos); o sinal é
  aplicado pela natureza da conta (macro `valor_natural_para_dre`).

Consequências práticas:

1. **Todo subtotal é uma soma simples** dos componentes. Não há regras de
   "subtrair custos" espalhadas pelo SQL.
2. **A soma de todas as linhas de um mês é o lucro líquido.** Isso vira um teste.
3. **`realizado - previsto > 0` é sempre favorável**: mais receita ou menos despesa.
   A coluna `is_favoravel_orcado` não precisa de regra por tipo de conta.

### 2.5 Regime de competência

A DRE usa `data_competencia` (quando o fato econômico ocorreu), não
`data_lancamento` (quando foi registrado). Lançamentos de fechamento (CMV, impostos,
comissões) são registrados de 1 a 5 dias após o fim do mês, mas pertencem ao mês de
competência.

### 2.6 Conversão de moeda

Licenças de software são cobradas em dólar. O valor em reais usa a **taxa de venda
da última cotação disponível até a data de competência** (fins de semana e feriados
usam o dia útil anterior). No SQL, isso é um `ASOF JOIN` do DuckDB, em
`int_lancamentos_convertidos`. O teste `assert_lancamentos_moeda_estrangeira_convertidos`
falha se a cotação usada tiver mais de 5 dias de defasagem (arquivo de câmbio atrasado).

### 2.7 Análises disponíveis em `rpt_dre_gerencial`

| Coluna | Fórmula | Uso |
|---|---|---|
| `valor_brl` | soma da linha no mês | DRE mensal |
| `valor_acumulado_ano_brl` | soma de janeiro até o mês | DRE acumulada (YTD) |
| `analise_vertical_pct` | `valor / receita_liquida_do_mes` | peso de cada linha sobre a receita (margens) |
| `valor_ano_anterior_brl` | realizado do mesmo mês do ano anterior | base de comparação |
| `analise_horizontal_pct` | `(valor - valor_ano_anterior) / abs(valor_ano_anterior)` | crescimento |

Cenários: `REALIZADO`, `ORCADO` e `FORECAST_VIGENTE`, na mesma grade (todas as linhas
em todos os meses), o que simplifica gráficos e tabelas dinâmicas.

## 3. Aging da carteira de cobrança

### 3.1 O que é

O aging classifica os títulos em aberto por tempo de atraso. É a principal
ferramenta do time de Crédito e Cobrança para priorizar ações e da Controladoria
para estimar perdas.

### 3.2 Fotografia histórica

`fct_aging_carteira` não mostra apenas a carteira de hoje: ela **reconstrói a
carteira em cada fim de mês** (data-base). Para cada data-base:

```text
saldo_aberto = valor_original - soma(recebimentos e baixas com data <= data_base)
dias_atraso  = data_base - data_vencimento
```

Somente títulos com `saldo_aberto > 0` entram. Isso permite responder "como estava a
carteira em março?" e calcular a evolução de indicadores.

### 3.3 Faixas e PDD

A política de crédito está no seed `faixas_aging.csv`:

| Faixa | Dias de atraso | % de PDD |
|---|---|---|
| A vencer | até 0 | 0,5% |
| Vencido 1 a 30 | 1 a 30 | 2% |
| Vencido 31 a 60 | 31 a 60 | 6% |
| Vencido 61 a 90 | 61 a 90 | 15% |
| Vencido 91 a 180 | 91 a 180 | 35% |
| Vencido 181 a 360 | 181 a 360 | 65% |
| Vencido mais de 360 | 361 ou mais | 100% |

```text
valor_pdd = saldo_aberto x percentual_pdd
```

É a **matriz de provisão**, abordagem simplificada de perda esperada prevista no
CPC 48 / IFRS 9 para recebíveis comerciais.

**PDD gerencial x perda contábil.** A PDD do aging é gerencial (não é lançada no
razão). No razão, a perda só é reconhecida quando o título é baixado como incobrável
(365 dias de atraso), na conta 5.2.05, que aparece na DRE como "Perdas com Créditos".
`rpt_indicadores_cobranca` mostra as duas visões lado a lado (`pdd_requerida_brl` e
`perdas_baixadas_mes_brl`).

### 3.4 Conciliação com a contabilidade

Toda fatura gera `D Contas a Receber / C Receita`; todo recebimento gera
`D Caixa / C Contas a Receber`; toda baixa gera `D Perdas / C Contas a Receber`.
Portanto:

```text
soma(saldo_aberto do aging na data-base) = saldo contábil da conta 1.1.02 na data-base
```

O teste `assert_aging_concilia_com_contas_a_receber` verifica essa igualdade em
**todas** as datas-base. É a conciliação que um analista de contas a receber faz
manualmente todo mês.

### 3.5 Indicadores (`rpt_indicadores_cobranca`)

| Indicador | Fórmula | Interpretação |
|---|---|---|
| Carteira total | soma do saldo em aberto | volume a receber |
| Inadimplência | vencido / carteira total | parcela da carteira em atraso |
| Inadimplência 90 (NPL 90) | vencido há mais de 90 dias / carteira total | atraso grave |
| PDD requerida | soma de `valor_pdd` | perda esperada |
| Cobertura da PDD | PDD / vencido há mais de 90 dias | quanto do atraso grave está provisionado |
| DSO | carteira total / faturamento dos últimos 90 dias x 90 | dias de faturamento "presos" no contas a receber |
| CEI | (carteira inicial + faturamento do mês - carteira final) / (carteira inicial + faturamento do mês - carteira final a vencer) | eficácia da cobrança no mês; perto de 1 é melhor |

## 4. Previsto x realizado

### 4.1 Versões de planejamento

| Versão | Exemplo | Conteúdo |
|---|---|---|
| Orçamento anual | `ORC-2026` | 12 meses projetados, aprovado em dezembro do ano anterior |
| Forecast 3+9 | `FCST-2026-03` | jan a mar realizados, abr a dez projetados |
| Forecast 6+6 | `FCST-2026-06` | jan a jun realizados, jul a dez projetados |
| Forecast 9+3 | `FCST-2026-09` | jan a set realizados, out a dez projetados |

Regras:

* Somente versões **APROVADAS** chegam aos marts. Rascunhos (simulações) são
  descartados em `int_planejamento_mensal`, e o teste `assert_apenas_versoes_aprovadas`
  garante isso.
* O **forecast vigente** de cada ano é o aprovado com o maior mês de corte
  (`dim_versao_planejamento.is_forecast_vigente`).
* Nos meses de 1 até o corte, o forecast deve ser **igual ao realizado**. O teste
  `assert_forecast_meses_fechados_iguais_ao_realizado` detecta forecasts com
  realizado editado manualmente ou carregado desatualizado.

### 4.2 Variações (`fct_orcado_vs_realizado`)

| Coluna | Fórmula |
|---|---|
| `variacao_orcado_brl` | `realizado - orcado` (só meses fechados) |
| `variacao_orcado_pct` | `(realizado - orcado) / abs(orcado)` |
| `is_favoravel_orcado` | `variacao_orcado_brl >= 0` |
| `variacao_forecast_brl` | `realizado - forecast_vigente` |
| `variacao_forecast_pct` | `(realizado - forecast) / abs(forecast)` |

Meses ainda não fechados têm `realizado_brl = 0`, `mes_fechado = false` e variações
nulas, para que não apareçam como desvios de -100%.

O modelo é **versionado** (v1 sem forecast, v2 com forecast). Ver
[04_data_contracts.md](04_data_contracts.md).

### 4.3 Acurácia do forecast (`fct_acuracia_forecast`, `rpt_acuracia_forecast`)

Para cada forecast aprovado, compara os meses que eram projeção e que hoje já estão
realizados, por linha da DRE:

| Métrica | Fórmula | Leitura |
|---|---|---|
| Erro | `forecast - realizado` | positivo = previsão otimista |
| WAPE | `soma abs(erro) / soma abs(realizado)` | erro relativo ponderado pelo tamanho; métrica principal |
| MAPE | `média de abs(erro) / abs(realizado)` | erro relativo médio; sensível a meses pequenos |
| Viés | `soma(erro) / soma abs(realizado)` | tendência sistemática de otimismo ou conservadorismo |
| Horizonte | `mês projetado - mês de corte` | quanto mais distante, maior o erro esperado |

## 5. Glossário

| Termo | Significado |
|---|---|
| AV / AH | Análise vertical / análise horizontal |
| CEI | Collection Effectiveness Index |
| CMV | Custo das Mercadorias Vendidas |
| Competência | Período em que o fato econômico ocorre, independente de pagamento |
| Data-base | Data de referência de uma fotografia de saldo (aqui, sempre fim de mês) |
| DSO | Days Sales Outstanding (prazo médio de recebimento) |
| EBITDA | Lucro antes de juros, impostos, depreciação e amortização |
| FP&A | Financial Planning & Analysis |
| LAIR | Lucro antes do imposto de renda |
| NPL 90 | Non-performing loans: carteira vencida há mais de 90 dias |
| PDD | Provisão para Devedores Duvidosos |
| Partidas dobradas | Todo lançamento tem débitos e créditos de mesmo valor |
| Rolling forecast | Revisão periódica da projeção do ano incorporando o realizado |
| WAPE / MAPE | Erros percentuais absolutos (ponderado / médio) |

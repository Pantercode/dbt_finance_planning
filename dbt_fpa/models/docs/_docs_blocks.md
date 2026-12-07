{% docs __overview__ %}

# Projeto dbt de FP&A - Aurora Distribuidora S.A. (empresa ficticia)

Este projeto transforma extracoes do ERP contabil, do sistema de cobranca, da
ferramenta de planejamento e de dados de mercado em tres produtos de dados de
Financas:

1. **DRE gerencial** (`fct_dre_gerencial`, `rpt_dre_gerencial`): demonstracao do
   resultado por mes, conta e centro de custo, com subtotais (Receita Liquida,
   Lucro Bruto, EBITDA, EBIT, LAIR, Lucro Liquido), analise vertical e horizontal.
2. **Aging da carteira de cobranca** (`fct_aging_carteira`, `rpt_aging_resumo`,
   `rpt_indicadores_cobranca`): fotografia mensal dos titulos em aberto por faixa
   de atraso, PDD por matriz de perda esperada, inadimplencia, DSO e CEI.
3. **Previsto x realizado** (`fct_orcado_vs_realizado`, `fct_acuracia_forecast`,
   `rpt_acuracia_forecast`): variacoes contra orcamento e forecast vigente e
   medicao da acuracia do processo de previsao (WAPE, MAPE, vies).

## Garantias de qualidade

| Mecanismo | Onde | O que garante |
|---|---|---|
| Data contracts | marts (`contract.enforced`) | nomes, tipos e restricoes das colunas publicas |
| Testes dbt | todas as camadas | integridade, dominios e conciliacoes contabeis |
| Unit tests dbt | regras criticas | logica de aging, sinais da DRE e variacoes |
| Great Expectations | banco de auditoria | distribuicoes e faixas de valores plausiveis |
| Write-Audit-Publish | Airflow + macro `wap_publicar` | so dado auditado chega a producao |
| Semantic Layer | MetricFlow | uma unica definicao de cada metrica financeira |

## Convencao de sinais

Todos os valores de DRE seguem a convencao: **receitas positivas, custos e
despesas negativos**. Consequencias: subtotais sao somas simples; a soma de
todas as linhas de um mes e o lucro liquido; e `realizado - previsto > 0` e
sempre favoravel.

Documentacao completa no diretorio `docs/` do repositorio.

{% enddocs %}


{% docs cnpj %}
CNPJ do cliente com 14 posicoes e sem mascara: 8 de raiz, 4 de filial (0001 =
matriz) e 2 digitos verificadores. Os dados sao ficticios: o gerador sorteia a
raiz e calcula os digitos verificadores (modulo 11), entao os numeros sao
validos mas nao se referem a empresas reais. Unico por cliente.

O teste generico `cnpj_valido` recalcula os digitos verificadores em SQL usando
`ascii(caractere) - 48` como valor de cada posicao. A mesma regra cobre o CNPJ
alfanumerico da Receita Federal (letras A-Z nas 12 primeiras posicoes, em vigor
a partir de julho de 2026), sem mudanca no teste.
{% enddocs %}


{% docs conta_id %}
Codigo da conta contabil no plano de contas do ERP, no formato `G.S.CC`
(grupo, subgrupo, conta). Exemplo: `3.1.01` = Receita Bruta de Vendas de
Mercadorias.
{% enddocs %}


{% docs natureza %}
Natureza contabil da conta: `D` (devedora: ativos, custos e despesas aumentam a
debito) ou `C` (credora: passivos e receitas aumentam a credito).
{% enddocs %}


{% docs centro_custo_id %}
Centro de custo responsavel pelo lancamento (`CC-nnn`). Cada centro de custo
pertence a uma unica unidade de negocio.
{% enddocs %}


{% docs unidade_negocio_id %}
Unidade de negocio: `UN-DIST` (Distribuicao de mercadorias), `UN-SERV`
(Servicos tecnicos) ou `UN-CORP` (Corporativo / areas de suporte).
{% enddocs %}


{% docs linha_dre_id %}
Linha da DRE gerencial a que a conta pertence, conforme o de-para mantido pelo
FP&A (seed `de_para_conta_dre`). Linhas possiveis estao no seed `estrutura_dre`.
{% enddocs %}


{% docs data_competencia %}
Data de competencia do fato economico (regime de competencia). E a data usada
na DRE, e nao a data em que o lancamento foi registrado (`data_lancamento`).
Lancamentos de fechamento sao registrados alguns dias apos o fim do mes, mas
pertencem ao mes de competencia.
{% enddocs %}


{% docs convencao_sinais_dre %}
Valor em BRL na convencao de sinais da DRE: receitas positivas, custos e
despesas negativos. A soma de todas as linhas de um periodo e o lucro liquido.
{% enddocs %}


{% docs cliente_id %}
Identificador do cliente no sistema de cobranca (`CLI-nnnn`).
{% enddocs %}


{% docs rating_credito %}
Classificacao de risco de credito do cliente: `A` (melhor) ate `D` (pior).
`NR` = nao classificado (cliente novo sem analise de credito concluida).
{% enddocs %}


{% docs fatura_id %}
Identificador do titulo a receber (`FT-nnnnnnn`).
{% enddocs %}


{% docs data_base %}
Data de referencia da fotografia da carteira (sempre um fim de mes). O saldo e
os dias de atraso sao calculados como estavam nesta data.
{% enddocs %}


{% docs dias_atraso %}
`data_base - data_vencimento`, em dias. Negativo ou zero = titulo a vencer;
positivo = titulo vencido.
{% enddocs %}


{% docs pdd %}
Provisao para Devedores Duvidosos gerencial: saldo em aberto multiplicado pelo
percentual da faixa de aging (matriz de provisao, abordagem simplificada de
perda esperada do CPC 48 / IFRS 9). Nao e lancada no razao; no razao a perda so
e reconhecida na baixa do titulo (conta 5.2.05).
{% enddocs %}


{% docs versao_id %}
Identificador da versao de planejamento. `ORC-AAAA` = orcamento anual;
`FCST-AAAA-MM` = forecast com realizado ate o mes MM e projecao do restante do
ano (ex.: `FCST-2026-09` = 9+3).
{% enddocs %}


{% docs variacao %}
Realizado menos previsto, na convencao de sinais da DRE. Positivo e sempre
favoravel (mais receita ou menos despesa). Nulo para meses ainda nao fechados.
{% enddocs %}


{% docs dso %}
Days Sales Outstanding: carteira total dividida pelo faturamento dos ultimos 90
dias, multiplicada por 90. Indica quantos dias de faturamento estao "presos" em
contas a receber.
{% enddocs %}


{% docs cei %}
Collection Effectiveness Index: (carteira inicial + faturamento do mes -
carteira final) / (carteira inicial + faturamento do mes - carteira final a
vencer). Mede quanto do que era cobravel no mes foi efetivamente cobrado.
Proximo de 1 = cobranca eficiente.
{% enddocs %}

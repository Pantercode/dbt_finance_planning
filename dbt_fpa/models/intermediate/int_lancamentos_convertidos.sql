-- =============================================================================
-- int_lancamentos_convertidos
-- Grao: uma linha por linha de lancamento VALIDO (nao cancelado).
--
-- Regras de negocio:
--   1. Remove rascunhos cancelados (status CANCELADO).
--   2. Converte valores em moeda estrangeira para BRL usando a taxa de VENDA da
--      ultima cotacao disponivel ate a data de competencia (ASOF JOIN do DuckDB).
--      Fins de semana e feriados usam a cotacao do dia util anterior.
--   3. Enriquecer com atributos da conta (natureza, conta de resultado) e da
--      unidade de negocio do centro de custo.
--   4. Calcula dois valores assinados em BRL:
--        valor_movimento_assinado_brl: debito +, credito -  (soma zero por lancamento)
--        valor_dre_brl:                credito +, debito -  (convencao da DRE)
-- =============================================================================

with lancamentos as (

    select *
    from {{ ref('stg_erp__lancamentos') }}
    where not is_cancelado

),

cambio as (

    select data_cotacao, moeda, taxa_venda
    from {{ ref('stg_mkt__cambio') }}

),

contas as (

    select conta_id, natureza, conta_de_resultado
    from {{ ref('stg_erp__plano_contas') }}

),

centros_custo as (

    select centro_custo_id, unidade_negocio_id
    from {{ ref('stg_erp__centros_custo') }}

),

convertido as (

    select
        l.*,
        cast(
            case when l.moeda = 'BRL' then 1 else c.taxa_venda end
            as decimal(10, 4)
        ) as taxa_cambio
    from lancamentos as l
    asof left join cambio as c
        on  l.moeda = c.moeda
        and l.data_competencia >= c.data_cotacao

)

select
    cv.lancamento_linha_id,
    cv.lancamento_id,
    cv.linha,
    cv.data_lancamento,
    cv.data_competencia,
    cast(date_trunc('month', cv.data_competencia) as date)             as mes_competencia,
    cv.conta_id,
    cv.centro_custo_id,
    cc.unidade_negocio_id,
    cv.tipo_movimento,
    cv.moeda,
    cv.valor_original,
    cv.taxa_cambio,
    {{ moeda('cv.valor_original * cv.taxa_cambio') }}                  as valor_brl,
    {{ moeda("case when cv.tipo_movimento = 'D' then cv.valor_original * cv.taxa_cambio
                   else -cv.valor_original * cv.taxa_cambio end") }}    as valor_movimento_assinado_brl,
    {{ moeda(valor_dre('cv.tipo_movimento', 'cv.valor_original * cv.taxa_cambio')) }}
                                                                        as valor_dre_brl,
    ct.natureza,
    ct.conta_de_resultado,
    cv.origem_lancamento,
    cv.documento_origem,
    cv.historico,
    cv.carregado_em
from convertido as cv
inner join contas as ct
    on cv.conta_id = ct.conta_id
inner join centros_custo as cc
    on cv.centro_custo_id = cc.centro_custo_id

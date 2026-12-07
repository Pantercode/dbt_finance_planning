-- =============================================================================
-- rpt_acuracia_forecast
-- Grao: versao de forecast x linha da DRE.
--
-- Metricas de acuracia (sobre os meses projetados que ja foram realizados):
--   WAPE  = soma |forecast - realizado| / soma |realizado|
--           (ponderado pelo tamanho da linha; e a metrica principal)
--   MAPE  = media de |forecast - realizado| / |realizado|
--   vies  = soma (forecast - realizado) / soma |realizado|
--           (positivo = previsao otimista; negativo = conservadora)
-- =============================================================================

with acuracia as (

    select * from {{ ref('fct_acuracia_forecast') }}

)

select
    cast({{ dbt_utils.generate_surrogate_key(['versao_id', 'linha_dre_id']) }} as varchar) as acuracia_resumo_sk,
    cast(versao_id as varchar)                                  as versao_id,
    cast(any_value(ano_fiscal) as integer)                      as ano_fiscal,
    cast(any_value(mes_corte) as integer)                       as mes_corte,
    cast(linha_dre_id as varchar)                               as linha_dre_id,
    cast(count(*) as bigint)                                    as meses_avaliados,
    {{ moeda('sum(forecast_brl)') }}                            as forecast_total_brl,
    {{ moeda('sum(realizado_brl)') }}                           as realizado_total_brl,
    cast({{ divisao_segura('sum(erro_absoluto_brl)', 'sum(abs(realizado_brl))') }} as double) as wape,
    cast(avg(erro_percentual_absoluto) as double)               as mape,
    cast({{ divisao_segura('sum(erro_brl)', 'sum(abs(realizado_brl))') }} as double)          as vies_pct
from acuracia
group by versao_id, linha_dre_id

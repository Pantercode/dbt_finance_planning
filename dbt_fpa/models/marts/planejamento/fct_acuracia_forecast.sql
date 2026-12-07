-- =============================================================================
-- fct_acuracia_forecast
-- Grao: versao de forecast x mes projetado x linha da DRE.
--
-- Mede a qualidade do processo de previsao: para cada forecast aprovado,
-- compara os meses que eram PROJECAO no momento da versao (mes > mes_corte) e
-- que hoje ja estao realizados.
--
--   horizonte_meses           -> quantos meses a frente do corte (1 = mes seguinte)
--   erro_brl                  -> forecast - realizado (positivo = otimista)
--   erro_percentual_absoluto  -> |erro| / |realizado| (base do MAPE)
--
-- A agregacao em WAPE, MAPE e vies por versao esta em rpt_acuracia_forecast.
-- Feita na linha da DRE (e nao por conta x centro de custo) porque e o nivel em
-- que o comite de FP&A discute a previsao.
-- =============================================================================

with forecast as (

    select p.versao_id, p.ano_fiscal, p.mes_corte, p.mes_referencia, p.linha_dre_id,
           sum(p.valor_brl) as forecast_brl
    from {{ ref('fct_planejamento') }} as p
    where p.cenario = 'FORECAST'
      and month(p.mes_referencia) > p.mes_corte
    group by all

),

realizado as (

    select mes_competencia as mes_referencia, linha_dre_id, sum(valor_brl) as realizado_brl
    from {{ ref('fct_dre_gerencial') }}
    group by all

),

ultimo_mes_fechado as (

    select max(mes_referencia) as mes from realizado

)

select
    cast({{ dbt_utils.generate_surrogate_key(['f.versao_id', 'f.mes_referencia', 'f.linha_dre_id']) }} as varchar)
                                                        as acuracia_sk,
    cast(f.versao_id as varchar)                        as versao_id,
    cast(f.ano_fiscal as integer)                       as ano_fiscal,
    cast(f.mes_corte as integer)                        as mes_corte,
    cast(f.mes_referencia as date)                      as mes_referencia,
    cast(month(f.mes_referencia) - f.mes_corte as integer) as horizonte_meses,
    cast(f.linha_dre_id as varchar)                     as linha_dre_id,
    {{ moeda('f.forecast_brl') }}                       as forecast_brl,
    {{ moeda('coalesce(r.realizado_brl, 0)') }}         as realizado_brl,
    {{ moeda('f.forecast_brl - coalesce(r.realizado_brl, 0)') }} as erro_brl,
    {{ moeda('abs(f.forecast_brl - coalesce(r.realizado_brl, 0))') }} as erro_absoluto_brl,
    cast({{ divisao_segura('abs(f.forecast_brl - coalesce(r.realizado_brl, 0))', 'r.realizado_brl') }} as double)
                                                        as erro_percentual_absoluto
from forecast as f
left join realizado as r
    on  f.mes_referencia = r.mes_referencia
    and f.linha_dre_id = r.linha_dre_id
where f.mes_referencia <= (select mes from ultimo_mes_fechado)

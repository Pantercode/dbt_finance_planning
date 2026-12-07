-- =============================================================================
-- Teste singular: assert_forecast_meses_fechados_iguais_ao_realizado
--
-- Regra de FP&A: em um forecast "m + (12-m)", os meses 1..m sao REALIZADOS.
-- Se o valor do forecast nesses meses divergir do razao, alguem editou o
-- realizado na ferramenta de planejamento (ou a carga do forecast esta
-- desatualizada). Isso distorce toda a analise de previsto x realizado.
--
-- Compara, por versao x mes x conta x centro de custo, o forecast com o
-- realizado contabil. Retorna as divergencias acima da tolerancia.
-- =============================================================================

with forecast_realizado as (

    select versao_id, mes_referencia, conta_id, centro_custo_id, sum(valor_brl) as valor_forecast
    from {{ ref('fct_planejamento') }}
    where cenario = 'FORECAST'
      and month(mes_referencia) <= mes_corte
    group by all

),

realizado as (

    select mes_competencia as mes_referencia, conta_id, centro_custo_id, sum(valor_brl) as valor_realizado
    from {{ ref('fct_dre_gerencial') }}
    group by all

)

select
    f.versao_id,
    f.mes_referencia,
    f.conta_id,
    f.centro_custo_id,
    f.valor_forecast,
    coalesce(r.valor_realizado, 0) as valor_realizado,
    f.valor_forecast - coalesce(r.valor_realizado, 0) as diferenca
from forecast_realizado as f
left join realizado as r
    on  f.mes_referencia = r.mes_referencia
    and f.conta_id = r.conta_id
    and f.centro_custo_id = r.centro_custo_id
where abs(f.valor_forecast - coalesce(r.valor_realizado, 0)) > {{ var('tolerancia_conciliacao_brl') }}

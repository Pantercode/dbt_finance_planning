-- =============================================================================
-- rpt_dre_gerencial
-- Grao: mes x cenario x linha da DRE (inclusive subtotais).
--
-- Cenarios:
--   REALIZADO          -> razao contabil
--   ORCADO             -> orcamento anual aprovado
--   FORECAST_VIGENTE   -> forecast aprovado mais recente de cada ano
--
-- Como os subtotais sao calculados:
--   1. Soma os valores por linha ANALITICA (receita bruta, deducoes, custos...).
--   2. Faz join com o seed composicao_dre, que lista os componentes analiticos de
--      cada linha (subtotais e analiticas). Como os sinais ja estao embutidos
--      (receitas +, despesas -), todo subtotal e uma soma simples.
--   3. A grade e "densa": toda linha da DRE aparece em todo mes de cada cenario,
--      mesmo com valor zero, o que simplifica relatorios e graficos.
--
-- Metricas de analise:
--   valor_acumulado_ano_brl  -> soma do ano ate o mes (YTD)
--   analise_vertical_pct     -> valor / receita liquida do mes (AV)
--   valor_ano_anterior_brl   -> REALIZADO do mesmo mes do ano anterior
--   analise_horizontal_pct   -> (valor / valor_ano_anterior) - 1 (AH)
-- =============================================================================

with estrutura as (

    select * from {{ ref('estrutura_dre') }}

),

composicao as (

    select * from {{ ref('composicao_dre') }}

),

analitico as (

    select 'REALIZADO' as cenario, mes_competencia as mes_referencia, linha_dre_id, sum(valor_brl) as valor
    from {{ ref('fct_dre_gerencial') }}
    group by all

    union all

    select 'ORCADO', mes_referencia, linha_dre_id, sum(valor_brl)
    from {{ ref('fct_planejamento') }}
    where cenario = 'ORCAMENTO'
    group by all

    union all

    select 'FORECAST_VIGENTE', p.mes_referencia, p.linha_dre_id, sum(p.valor_brl)
    from {{ ref('fct_planejamento') }} as p
    inner join {{ ref('dim_versao_planejamento') }} as v
        on p.versao_id = v.versao_id
    where v.is_forecast_vigente
    group by all

),

grade as (

    select distinct a.cenario, a.mes_referencia, e.linha_dre_id
    from analitico as a
    cross join estrutura as e

),

valores_linha as (

    select
        g.cenario,
        g.mes_referencia,
        g.linha_dre_id,
        coalesce(sum(a.valor), 0) as valor_brl
    from grade as g
    inner join composicao as c
        on g.linha_dre_id = c.linha_dre_id
    left join analitico as a
        on  a.cenario = g.cenario
        and a.mes_referencia = g.mes_referencia
        and a.linha_dre_id = c.componente_linha_dre_id
    group by all

),

com_analises as (

    select
        v.*,
        sum(v.valor_brl) over (
            partition by v.cenario, v.linha_dre_id, year(v.mes_referencia)
            order by v.mes_referencia
            rows between unbounded preceding and current row
        ) as valor_acumulado_ano_brl,
        max(case when v.linha_dre_id = 'RECEITA_LIQUIDA' then v.valor_brl end) over (
            partition by v.cenario, v.mes_referencia
        ) as receita_liquida_mes_brl
    from valores_linha as v

),

realizado_ano_anterior as (

    select mes_referencia + interval 1 year as mes_referencia, linha_dre_id, valor_brl
    from valores_linha
    where cenario = 'REALIZADO'

)

select
    cast({{ dbt_utils.generate_surrogate_key(['a.cenario', 'a.mes_referencia', 'a.linha_dre_id']) }} as varchar)
                                                                    as rpt_sk,
    cast(a.cenario as varchar)                                      as cenario,
    cast(a.mes_referencia as date)                                  as mes_referencia,
    cast(year(a.mes_referencia) as integer)                         as ano,
    cast(a.linha_dre_id as varchar)                                 as linha_dre_id,
    cast(e.descricao as varchar)                                    as linha_dre_descricao,
    cast(e.ordem as integer)                                        as ordem,
    cast(e.tipo_linha as varchar)                                   as tipo_linha,
    cast(e.destaque as boolean)                                     as destaque,
    {{ moeda('a.valor_brl') }}                                      as valor_brl,
    {{ moeda('a.valor_acumulado_ano_brl') }}                        as valor_acumulado_ano_brl,
    cast({{ divisao_segura('a.valor_brl', 'a.receita_liquida_mes_brl') }} as double)
                                                                    as analise_vertical_pct,
    cast(aa.valor_brl as decimal(18, 2))                            as valor_ano_anterior_brl,
    cast({{ divisao_segura('a.valor_brl - aa.valor_brl', 'aa.valor_brl') }} as double)
                                                                    as analise_horizontal_pct
from com_analises as a
inner join estrutura as e
    on a.linha_dre_id = e.linha_dre_id
left join realizado_ano_anterior as aa
    on  a.mes_referencia = aa.mes_referencia
    and a.linha_dre_id = aa.linha_dre_id

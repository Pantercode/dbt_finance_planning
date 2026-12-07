-- =============================================================================
-- fct_planejamento
-- Grao: versao aprovada x mes x conta x centro de custo.
-- Contem orcamento e todos os forecasts aprovados, na convencao de sinais da
-- DRE (receitas +, despesas -), com a linha da DRE ja resolvida.
-- =============================================================================

with planejamento as (

    select * from {{ ref('int_planejamento_mensal') }}

),

contas as (

    select conta_id, linha_dre_id
    from {{ ref('dim_conta') }}

)

select
    cast({{ dbt_utils.generate_surrogate_key(['p.versao_id', 'p.mes_referencia', 'p.conta_id', 'p.centro_custo_id']) }}
         as varchar)                            as planejamento_sk,
    cast(p.versao_id as varchar)                as versao_id,
    cast(p.cenario as varchar)                  as cenario,
    cast(p.ano_fiscal as integer)               as ano_fiscal,
    cast(p.mes_corte as integer)                as mes_corte,
    cast(p.mes_referencia as date)              as mes_referencia,
    cast(p.conta_id as varchar)                 as conta_id,
    cast(p.centro_custo_id as varchar)          as centro_custo_id,
    cast(p.unidade_negocio_id as varchar)       as unidade_negocio_id,
    cast(c.linha_dre_id as varchar)             as linha_dre_id,
    cast(p.valor_brl as decimal(18, 2))         as valor_brl
from planejamento as p
left join contas as c
    on p.conta_id = c.conta_id

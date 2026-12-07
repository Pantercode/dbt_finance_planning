-- =============================================================================
-- fct_dre_gerencial
-- Grao: mes de competencia x conta contabil x centro de custo (realizado).
--
-- Fonte: fct_lancamentos_contabeis, apenas contas de resultado.
-- Convencao de sinais: receitas positivas, custos e despesas negativos. Assim,
-- a soma de todas as linhas de um mes e o lucro liquido do mes.
--
-- Este e o fato "analitico" da DRE. A DRE formatada (com subtotais, analise
-- vertical e horizontal) esta em reports.rpt_dre_gerencial.
-- =============================================================================

with lancamentos as (

    select *
    from {{ ref('fct_lancamentos_contabeis') }}
    where conta_de_resultado

),

contas as (

    select conta_id, linha_dre_id
    from {{ ref('dim_conta') }}

),

agregado as (

    select
        l.mes_competencia,
        l.conta_id,
        l.centro_custo_id,
        l.unidade_negocio_id,
        c.linha_dre_id,
        sum(l.valor_dre_brl)            as valor_brl,
        count(*)                        as qtd_lancamentos
    from lancamentos as l
    inner join contas as c
        on l.conta_id = c.conta_id
    group by all

)

select
    cast({{ dbt_utils.generate_surrogate_key(['mes_competencia', 'conta_id', 'centro_custo_id']) }} as varchar)
                                                    as dre_sk,
    cast(mes_competencia as date)                   as mes_competencia,
    cast(year(mes_competencia) as integer)          as ano,
    cast(conta_id as varchar)                       as conta_id,
    cast(centro_custo_id as varchar)                as centro_custo_id,
    cast(unidade_negocio_id as varchar)             as unidade_negocio_id,
    cast(linha_dre_id as varchar)                   as linha_dre_id,
    {{ moeda('valor_brl') }}                        as valor_brl,
    cast(qtd_lancamentos as bigint)                 as qtd_lancamentos
from agregado

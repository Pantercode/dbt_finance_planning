-- =============================================================================
-- rpt_aging_resumo
-- Grao: data-base x faixa de aging (grade densa: todas as faixas em todas as
-- datas-base, mesmo sem titulos).
-- E a tabela classica de aging apresentada ao comite de credito.
-- =============================================================================

with aging as (

    select * from {{ ref('fct_aging_carteira') }}

),

faixas as (

    select * from {{ ref('faixas_aging') }}

),

grade as (

    select d.data_base, f.faixa_aging_id, f.descricao, f.ordem, f.percentual_pdd
    from (select distinct data_base from aging) as d
    cross join faixas as f

),

agregado as (

    select
        g.data_base,
        g.faixa_aging_id,
        g.descricao,
        g.ordem,
        g.percentual_pdd,
        count(a.fatura_id)                      as qtd_titulos,
        count(distinct a.cliente_id)            as qtd_clientes,
        coalesce(sum(a.saldo_aberto), 0)        as saldo_aberto_brl,
        coalesce(sum(a.valor_pdd), 0)           as valor_pdd_brl
    from grade as g
    left join aging as a
        on  a.data_base = g.data_base
        and a.faixa_aging_id = g.faixa_aging_id
    group by all

)

select
    cast({{ dbt_utils.generate_surrogate_key(['data_base', 'faixa_aging_id']) }} as varchar) as aging_resumo_sk,
    cast(data_base as date)                                 as data_base,
    cast(faixa_aging_id as varchar)                         as faixa_aging_id,
    cast(descricao as varchar)                              as faixa_aging_descricao,
    cast(ordem as integer)                                  as faixa_ordem,
    cast(percentual_pdd as decimal(6, 4))                   as percentual_pdd,
    cast(qtd_titulos as bigint)                             as qtd_titulos,
    cast(qtd_clientes as bigint)                            as qtd_clientes,
    {{ moeda('saldo_aberto_brl') }}                         as saldo_aberto_brl,
    {{ moeda('valor_pdd_brl') }}                            as valor_pdd_brl,
    cast({{ divisao_segura('saldo_aberto_brl', 'sum(saldo_aberto_brl) over (partition by data_base)') }} as double)
                                                            as participacao_carteira_pct
from agregado

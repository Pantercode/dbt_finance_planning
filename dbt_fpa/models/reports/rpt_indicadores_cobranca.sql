-- =============================================================================
-- rpt_indicadores_cobranca
-- Grao: data-base (fim de mes).
--
-- Indicadores de Credito e Cobranca:
--   carteira_total_brl        saldo em aberto total
--   carteira_vencida_brl      saldo de titulos com dias_atraso > 0
--   inadimplencia_pct         vencido / total
--   inadimplencia_90_pct      vencido ha mais de 90 dias / total (NPL 90)
--   pdd_requerida_brl         provisao pela matriz de perda esperada
--   cobertura_pdd_90_pct      PDD / vencido > 90 dias
--   faturamento_mes_brl       faturas emitidas no mes
--   faturamento_90d_brl       faturas emitidas nos ultimos 90 dias
--   dso_dias                  carteira_total / faturamento_90d x 90
--   recebido_mes_brl          pagamentos recebidos no mes
--   perdas_baixadas_mes_brl   baixas por perda no mes (efeito no razao)
--   cei_pct                   Collection Effectiveness Index:
--                             (carteira inicial + faturamento - carteira final)
--                             / (carteira inicial + faturamento - carteira final a vencer)
-- =============================================================================

with aging as (

    select * from {{ ref('fct_aging_carteira') }}

),

faturas as (

    select * from {{ ref('stg_cob__faturas') }}

),

recebimentos as (

    select * from {{ ref('stg_cob__recebimentos') }}

),

carteira as (

    select
        data_base,
        sum(saldo_aberto)                                           as carteira_total,
        sum(case when is_vencido then saldo_aberto else 0 end)      as carteira_vencida,
        sum(case when not is_vencido then saldo_aberto else 0 end)  as carteira_a_vencer,
        sum(case when dias_atraso > 90 then saldo_aberto else 0 end) as carteira_vencida_90,
        sum(valor_pdd)                                              as pdd_requerida,
        count(distinct cliente_id)                                  as qtd_clientes_com_saldo,
        count(distinct case when is_vencido then cliente_id end)    as qtd_clientes_inadimplentes
    from aging
    group by data_base

),

movimentos as (

    select
        c.data_base,
        (select coalesce(sum(f.valor_bruto), 0) from faturas as f
          where f.data_emissao > c.data_base - interval 1 month
            and f.data_emissao <= c.data_base
            and month(f.data_emissao) = month(c.data_base))         as faturamento_mes,
        (select coalesce(sum(f.valor_bruto), 0) from faturas as f
          where f.data_emissao > c.data_base - interval 90 day
            and f.data_emissao <= c.data_base)                      as faturamento_90d,
        (select coalesce(sum(r.valor_recebido), 0) from recebimentos as r
          where r.tipo_recebimento = 'PAGAMENTO'
            and date_trunc('month', r.data_recebimento) = date_trunc('month', c.data_base)) as recebido_mes,
        (select coalesce(sum(r.valor_recebido), 0) from recebimentos as r
          where r.tipo_recebimento = 'BAIXA_PERDA'
            and date_trunc('month', r.data_recebimento) = date_trunc('month', c.data_base)) as perdas_mes
    from carteira as c

),

combinado as (

    select
        c.*,
        m.faturamento_mes,
        m.faturamento_90d,
        m.recebido_mes,
        m.perdas_mes,
        lag(c.carteira_total) over (order by c.data_base) as carteira_inicial
    from carteira as c
    inner join movimentos as m
        on c.data_base = m.data_base

)

select
    cast(data_base as date)                                         as data_base,
    {{ moeda('carteira_total') }}                                   as carteira_total_brl,
    {{ moeda('carteira_a_vencer') }}                                as carteira_a_vencer_brl,
    {{ moeda('carteira_vencida') }}                                 as carteira_vencida_brl,
    {{ moeda('carteira_vencida_90') }}                              as carteira_vencida_90_brl,
    cast({{ divisao_segura('carteira_vencida', 'carteira_total') }} as double)    as inadimplencia_pct,
    cast({{ divisao_segura('carteira_vencida_90', 'carteira_total') }} as double) as inadimplencia_90_pct,
    {{ moeda('pdd_requerida') }}                                    as pdd_requerida_brl,
    cast({{ divisao_segura('pdd_requerida', 'carteira_vencida_90') }} as double)  as cobertura_pdd_90_pct,
    cast(qtd_clientes_com_saldo as bigint)                          as qtd_clientes_com_saldo,
    cast(qtd_clientes_inadimplentes as bigint)                      as qtd_clientes_inadimplentes,
    {{ moeda('faturamento_mes') }}                                  as faturamento_mes_brl,
    {{ moeda('faturamento_90d') }}                                  as faturamento_90d_brl,
    cast(case when faturamento_90d > 0 then carteira_total / faturamento_90d * 90 end as double)
                                                                    as dso_dias,
    {{ moeda('recebido_mes') }}                                     as recebido_mes_brl,
    {{ moeda('perdas_mes') }}                                       as perdas_baixadas_mes_brl,
    cast({{ divisao_segura(
            'carteira_inicial + faturamento_mes - carteira_total',
            'carteira_inicial + faturamento_mes - carteira_a_vencer') }} as double)
                                                                    as cei_pct
from combinado

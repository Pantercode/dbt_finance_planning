-- =============================================================================
-- int_posicao_faturas_data_base
-- Grao: data-base (fim de mes) x fatura com saldo em aberto na data-base.
--
-- Como funciona:
--   * As datas-base sao todos os fins de mes entre a primeira emissao e a ultima
--     movimentacao conhecida.
--   * Para cada data-base consideramos as faturas emitidas ate aquela data e
--     somamos as liquidacoes (pagamentos e baixas por perda) ocorridas ate ela.
--   * saldo_aberto = valor_bruto - liquidado. So permanecem titulos com saldo.
--
-- Isso permite reconstruir o aging de QUALQUER mes passado (fotografia
-- historica), e nao apenas o aging de hoje, algo essencial para analisar a
-- evolucao da carteira e calcular DSO e CEI mes a mes.
-- =============================================================================

with faturas as (

    select * from {{ ref('stg_cob__faturas') }}

),

recebimentos as (

    select fatura_id, data_recebimento, valor_recebido
    from {{ ref('stg_cob__recebimentos') }}

),

limites as (

    select
        min(data_emissao) as primeira_emissao,
        greatest(
            max(data_emissao),
            (select max(data_recebimento) from recebimentos)
        ) as ultima_movimentacao
    from faturas

),

datas_base as (

    select c.data as data_base
    from {{ ref('dim_calendario') }} as c
    cross join limites as l
    where c.fim_de_mes
      and c.data >= l.primeira_emissao
      and c.data <= last_day(l.ultima_movimentacao)

),

posicao as (

    select
        d.data_base,
        f.fatura_id,
        f.cliente_id,
        f.unidade_negocio_id,
        f.centro_custo_id,
        f.data_emissao,
        f.data_vencimento,
        f.valor_bruto,
        coalesce(sum(r.valor_recebido), 0) as valor_liquidado
    from datas_base as d
    inner join faturas as f
        on f.data_emissao <= d.data_base
    left join recebimentos as r
        on  r.fatura_id = f.fatura_id
        and r.data_recebimento <= d.data_base
    group by all

)

select
    *,
    valor_bruto - valor_liquidado                       as saldo_aberto,
    cast(date_diff('day', data_vencimento, data_base) as integer) as dias_atraso
from posicao
where valor_bruto - valor_liquidado > 0.005

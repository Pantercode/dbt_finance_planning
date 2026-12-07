-- =============================================================================
-- int_saldo_contas_receber_razao
-- Grao: data-base (fim de mes).
--
-- Saldo contabil acumulado da conta 1.1.02 (Contas a Receber de Clientes) em
-- cada data-base, calculado a partir do razao. Usado pelo teste
-- assert_aging_concilia_com_contas_a_receber: o saldo da carteira (aging) tem
-- que ser igual ao saldo contabil. Se nao for, existe titulo sem contabilizacao
-- ou lancamento contabil sem titulo, e os numeros NAO podem ser publicados.
-- =============================================================================

{{ config(materialized='view') }}

with datas_base as (

    select distinct data_base
    from {{ ref('int_posicao_faturas_data_base') }}

),

movimentos as (

    select data_competencia, valor_movimento_assinado_brl
    from {{ ref('fct_lancamentos_contabeis') }}
    where conta_id = '1.1.02'

)

select
    d.data_base,
    coalesce(sum(m.valor_movimento_assinado_brl), 0) as saldo_contabil_brl
from datas_base as d
left join movimentos as m
    on m.data_competencia <= d.data_base
group by d.data_base

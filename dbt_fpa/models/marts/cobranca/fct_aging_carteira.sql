-- =============================================================================
-- fct_aging_carteira
-- Grao: data-base (fim de mes) x fatura com saldo em aberto.
--
-- Para cada titulo em aberto em cada fim de mes:
--   * dias_atraso   = data_base - data_vencimento (negativo = a vencer)
--   * faixa de aging conforme a politica de credito (seed faixas_aging)
--   * valor_pdd     = saldo_aberto x percentual de provisao da faixa
--                     (matriz de provisao, perda esperada simplificada)
--
-- Observacao contabil: a PDD calculada aqui e GERENCIAL (perda esperada). No
-- razao, a perda so e reconhecida na baixa do titulo (conta 5.2.05). A
-- comparacao entre as duas visoes esta em rpt_indicadores_cobranca.
-- =============================================================================

with posicao as (

    select * from {{ ref('int_posicao_faturas_data_base') }}

),

faixas as (

    select * from {{ ref('faixas_aging') }}

),

classificado as (

    select
        p.*,
        f.faixa_aging_id,
        f.descricao             as faixa_aging_descricao,
        f.ordem                 as faixa_ordem,
        f.percentual_pdd
    from posicao as p
    inner join faixas as f
        on p.dias_atraso between f.dias_min and f.dias_max

)

select
    cast({{ dbt_utils.generate_surrogate_key(['data_base', 'fatura_id']) }} as varchar) as aging_sk,
    cast(data_base as date)                         as data_base,
    cast(fatura_id as varchar)                      as fatura_id,
    cast(cliente_id as varchar)                     as cliente_id,
    cast(unidade_negocio_id as varchar)             as unidade_negocio_id,
    cast(centro_custo_id as varchar)                as centro_custo_id,
    cast(data_emissao as date)                      as data_emissao,
    cast(data_vencimento as date)                   as data_vencimento,
    cast(valor_bruto as decimal(18, 2))             as valor_original,
    cast(valor_liquidado as decimal(18, 2))         as valor_liquidado,
    cast(saldo_aberto as decimal(18, 2))            as saldo_aberto,
    cast(dias_atraso as integer)                    as dias_atraso,
    cast(faixa_aging_id as varchar)                 as faixa_aging_id,
    cast(faixa_aging_descricao as varchar)          as faixa_aging_descricao,
    cast(faixa_ordem as integer)                    as faixa_ordem,
    cast(percentual_pdd as decimal(6, 4))           as percentual_pdd,
    {{ moeda('saldo_aberto * percentual_pdd') }}    as valor_pdd,
    cast(dias_atraso > 0 as boolean)                as is_vencido
from classificado

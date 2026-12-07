-- =============================================================================
-- fct_lancamentos_contabeis
-- Grao: uma linha de lancamento contabil valido (lancamento_linha_id).
--
-- Materializacao INCREMENTAL (delete+insert):
--   * Na primeira execucao (ou com --full-refresh) processa todo o historico.
--   * Nas seguintes, processa apenas linhas carregadas a partir de
--     max(carregado_em) - lookback_dias_incremental. A janela de lookback
--     absorve dados que chegam atrasados e reprocessamentos da origem.
--   * delete+insert pela chave unica garante idempotencia: reprocessar a mesma
--     janela nao duplica linhas.
--
-- Contrato (data contract) aplicado: nomes, tipos e restricoes das colunas sao
-- verificados pelo dbt antes de materializar (ver _financeiro.yml).
-- =============================================================================

{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'delete+insert',
        unique_key = 'lancamento_linha_id',
        on_schema_change = 'append_new_columns'
    )
}}

with lancamentos as (

    select * from {{ ref('int_lancamentos_convertidos') }}

    {% if is_incremental() %}
    where carregado_em > (
        select coalesce(max(carregado_em), timestamp '1900-01-01')
               - to_days({{ var('lookback_dias_incremental') }})
        from {{ this }}
    )
    {% endif %}

)

select
    cast(lancamento_linha_id as varchar)            as lancamento_linha_id,
    cast(lancamento_id as varchar)                  as lancamento_id,
    cast(linha as integer)                          as linha,
    cast(data_lancamento as date)                   as data_lancamento,
    cast(data_competencia as date)                  as data_competencia,
    cast(mes_competencia as date)                   as mes_competencia,
    cast(conta_id as varchar)                       as conta_id,
    cast(centro_custo_id as varchar)                as centro_custo_id,
    cast(unidade_negocio_id as varchar)             as unidade_negocio_id,
    cast(tipo_movimento as varchar)                 as tipo_movimento,
    cast(moeda as varchar)                          as moeda,
    cast(valor_original as decimal(18, 2))          as valor_original,
    cast(taxa_cambio as decimal(10, 4))             as taxa_cambio,
    cast(valor_brl as decimal(18, 2))               as valor_brl,
    cast(valor_movimento_assinado_brl as decimal(18, 2)) as valor_movimento_assinado_brl,
    cast(valor_dre_brl as decimal(18, 2))           as valor_dre_brl,
    cast(conta_de_resultado as boolean)             as conta_de_resultado,
    cast(origem_lancamento as varchar)              as origem_lancamento,
    cast(documento_origem as varchar)               as documento_origem,
    cast(historico as varchar)                      as historico,
    cast(carregado_em as timestamp)                 as carregado_em
from lancamentos

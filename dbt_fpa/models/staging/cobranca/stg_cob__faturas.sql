-- =============================================================================
-- stg_cob__faturas
-- Grao: uma linha por fatura (titulo a receber).
--
-- Deduplicacao: o sistema de cobranca pode reextrair o mesmo titulo. Mantemos a
-- versao com _extraido_em mais recente (QUALIFY com row_number). O teste de
-- unicidade em fatura_id garante que a deduplicacao funcionou.
-- =============================================================================

with origem as (

    select * from {{ source('cobranca', 'faturas') }}

),

deduplicado as (

    select *
    from origem
    qualify row_number() over (partition by fatura_id order by _extraido_em desc) = 1

)

select
    trim(fatura_id)                         as fatura_id,
    trim(cliente_id)                        as cliente_id,
    upper(trim(unidade_negocio_id))         as unidade_negocio_id,
    upper(trim(centro_custo_id))            as centro_custo_id,
    cast(data_emissao as date)              as data_emissao,
    cast(data_vencimento as date)           as data_vencimento,
    cast(valor_bruto as decimal(18, 2))     as valor_bruto,
    upper(trim(moeda))                      as moeda,
    cast(_extraido_em as timestamp)         as extraido_em
from deduplicado

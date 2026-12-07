-- =============================================================================
-- stg_erp__centros_custo
-- Grao: uma linha por centro de custo.
-- =============================================================================

with origem as (

    select * from {{ source('erp', 'centros_custo') }}

)

select
    upper(trim(centro_custo_id))        as centro_custo_id,
    trim(centro_custo_nome)             as centro_custo_nome,
    upper(trim(unidade_negocio_id))     as unidade_negocio_id,
    trim(unidade_negocio_nome)          as unidade_negocio_nome,
    trim(responsavel)                   as responsavel,
    cast(ativo as boolean)              as ativo
from origem

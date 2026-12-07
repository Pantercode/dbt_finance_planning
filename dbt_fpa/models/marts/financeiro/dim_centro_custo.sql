-- =============================================================================
-- dim_centro_custo
-- Grao: um centro de custo, com a unidade de negocio a que pertence.
-- =============================================================================

select
    centro_custo_id,
    centro_custo_nome,
    unidade_negocio_id,
    unidade_negocio_nome,
    responsavel,
    ativo
from {{ ref('stg_erp__centros_custo') }}

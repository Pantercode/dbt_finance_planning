-- =============================================================================
-- dim_cliente
-- Grao: um cliente (estado atual). O historico de mudancas de rating e limite
-- de credito fica no snapshot snap_clientes_credito (SCD tipo 2).
-- =============================================================================

select
    cast(cliente_id as varchar)                     as cliente_id,
    cast(cnpj as varchar)                           as cnpj,
    cast(
        substr(cnpj, 1, 2) || '.' || substr(cnpj, 3, 3) || '.' || substr(cnpj, 6, 3)
        || '/' || substr(cnpj, 9, 4) || '-' || substr(cnpj, 13, 2)
        as varchar
    )                                               as cnpj_formatado,
    cast(razao_social as varchar)                   as razao_social,
    cast(segmento as varchar)                       as segmento,
    cast(uf as varchar)                             as uf,
    cast(
        case
            when uf in ('SP', 'RJ', 'MG', 'ES') then 'SUDESTE'
            when uf in ('PR', 'SC', 'RS') then 'SUL'
            when uf in ('BA', 'PE', 'CE', 'RN', 'PB', 'AL', 'SE', 'PI', 'MA') then 'NORDESTE'
            when uf in ('GO', 'MT', 'MS', 'DF') then 'CENTRO_OESTE'
            else 'NORTE'
        end as varchar
    )                                               as regiao,
    cast(rating_credito as varchar)                 as rating_credito,
    cast(limite_credito as decimal(18, 2))          as limite_credito,
    cast(prazo_padrao_dias as integer)              as prazo_padrao_dias,
    cast(data_cadastro as date)                     as data_cadastro
from {{ ref('stg_cob__clientes') }}

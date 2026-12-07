-- =============================================================================
-- stg_mkt__cambio
-- Grao: moeda x data da cotacao (somente dias uteis).
-- =============================================================================

with origem as (

    select * from {{ source('mercado', 'cambio') }}

)

select
    cast(data_cotacao as date)              as data_cotacao,
    upper(trim(moeda))                      as moeda,
    cast(taxa_compra as decimal(10, 4))     as taxa_compra,
    cast(taxa_venda as decimal(10, 4))      as taxa_venda
from origem

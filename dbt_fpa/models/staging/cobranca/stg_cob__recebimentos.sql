-- =============================================================================
-- stg_cob__recebimentos
-- Grao: uma linha por recebimento (liquidacao total ou parcial de um titulo).
-- =============================================================================

with origem as (

    select * from {{ source('cobranca', 'recebimentos') }}

)

select
    trim(recebimento_id)                        as recebimento_id,
    trim(fatura_id)                             as fatura_id,
    cast(data_recebimento as date)              as data_recebimento,
    cast(valor_recebido as decimal(18, 2))      as valor_recebido,
    upper(trim(tipo_recebimento))               as tipo_recebimento,
    upper(trim(meio_pagamento))                 as meio_pagamento
from origem

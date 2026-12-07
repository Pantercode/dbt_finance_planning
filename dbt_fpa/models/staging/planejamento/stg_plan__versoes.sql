-- =============================================================================
-- stg_plan__versoes
-- Grao: uma linha por versao de planejamento (orcamento ou forecast).
-- =============================================================================

with origem as (

    select * from {{ source('planejamento', 'versoes') }}

)

select
    trim(versao_id)                     as versao_id,
    upper(trim(cenario))                as cenario,
    cast(ano_fiscal as integer)         as ano_fiscal,
    cast(mes_corte as integer)          as mes_corte,
    trim(descricao)                     as descricao,
    upper(trim(status))                 as status,
    cast(data_aprovacao as date)        as data_aprovacao,
    trim(aprovado_por)                  as aprovado_por
from origem

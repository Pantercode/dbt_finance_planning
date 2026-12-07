-- =============================================================================
-- stg_plan__valores
-- Grao: versao x mes x conta (codigo compacto) x centro de custo.
-- O codigo da conta chega sem pontos ("3101"); a traducao para o conta_id do
-- ERP acontece na camada intermediate (int_planejamento_mensal).
-- =============================================================================

with origem as (

    select * from {{ source('planejamento', 'valores') }}

)

select
    trim(versao_id)                     as versao_id,
    cast(mes_referencia as date)        as mes_referencia,
    trim(conta_codigo)                  as conta_codigo_compacto,
    upper(trim(centro_custo_id))        as centro_custo_id,
    cast(valor as decimal(18, 2))       as valor_natural,
    cast(_exportado_em as timestamp)    as exportado_em
from origem

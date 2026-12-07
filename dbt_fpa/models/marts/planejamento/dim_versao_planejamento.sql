-- =============================================================================
-- dim_versao_planejamento
-- Grao: uma versao de planejamento APROVADA.
-- is_forecast_vigente: para cada ano fiscal, o forecast aprovado com o maior
-- mes de corte (o mais recente). E ele que o "Previsto" usa nas comparacoes.
-- =============================================================================

with versoes as (

    select *
    from {{ ref('stg_plan__versoes') }}
    where status = 'APROVADO'

),

ranqueado as (

    select
        *,
        case
            when cenario = 'FORECAST'
                then row_number() over (partition by ano_fiscal, cenario order by mes_corte desc) = 1
            else false
        end as is_forecast_vigente
    from versoes

)

select
    cast(versao_id as varchar)          as versao_id,
    cast(cenario as varchar)            as cenario,
    cast(ano_fiscal as integer)         as ano_fiscal,
    cast(mes_corte as integer)          as mes_corte,
    cast(descricao as varchar)          as descricao,
    cast(status as varchar)             as status,
    cast(data_aprovacao as date)        as data_aprovacao,
    cast(aprovado_por as varchar)       as aprovado_por,
    cast(is_forecast_vigente as boolean) as is_forecast_vigente
from ranqueado

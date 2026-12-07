-- =============================================================================
-- dim_calendario
-- Grao: um dia. Calendario corporativo usado por todos os marts e, atraves de
-- metricflow_time_spine, pelo Semantic Layer.
-- Intervalo controlado pelas vars calendario_inicio e calendario_fim.
-- =============================================================================

with dias as (

    select cast(unnest(generate_series(
        cast('{{ var("calendario_inicio") }}' as date),
        cast('{{ var("calendario_fim") }}' as date),
        interval 1 day
    )) as date) as data

)

select
    data,
    cast(year(data) as integer)                                     as ano,
    cast(quarter(data) as integer)                                  as trimestre,
    cast(month(data) as integer)                                    as mes,
    strftime(data, '%Y-%m')                                         as ano_mes,
    cast(date_trunc('month', data) as date)                         as primeiro_dia_mes,
    cast(last_day(data) as date)                                    as ultimo_dia_mes,
    list_extract(
        ['Janeiro', 'Fevereiro', 'Marco', 'Abril', 'Maio', 'Junho', 'Julho',
         'Agosto', 'Setembro', 'Outubro', 'Novembro', 'Dezembro'],
        month(data)
    )                                                               as nome_mes,
    cast(isodow(data) as integer)                                   as dia_semana_iso,
    isodow(data) <= 5                                               as dia_util,
    data = last_day(data)                                           as fim_de_mes
from dias

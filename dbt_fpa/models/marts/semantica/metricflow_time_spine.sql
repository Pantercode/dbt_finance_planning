-- =============================================================================
-- metricflow_time_spine
-- Time spine exigido pelo MetricFlow (dbt Semantic Layer). Uma linha por dia,
-- usada para metricas cumulativas (acumulado no ano), offsets (mesmo mes do ano
-- anterior) e para preencher periodos sem dados.
-- =============================================================================

select data as date_day
from {{ ref('dim_calendario') }}

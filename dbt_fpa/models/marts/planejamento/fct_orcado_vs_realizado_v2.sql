-- =============================================================================
-- fct_orcado_vs_realizado (versao 2 - vigente)
-- Grao: mes x conta x centro de custo, para os anos fiscais que possuem
-- orcamento aprovado.
--
-- Compara tres visoes do mesmo numero:
--   realizado_brl  -> razao contabil (fct_dre_gerencial)
--   orcado_brl     -> orcamento anual aprovado
--   forecast_brl   -> forecast vigente (o mais recente aprovado no ano)
--
-- Convencao de sinais da DRE (receitas +, despesas -). Consequencia importante:
-- variacao = realizado - previsto e SEMPRE favoravel quando positiva, seja em
-- receita (vendeu mais) ou em despesa (gastou menos). Nao e preciso inverter
-- sinal por tipo de conta.
--
-- Meses ainda nao fechados (posteriores ao ultimo mes com realizado) ficam com
-- realizado_brl = 0 e variacoes nulas; use mes_fechado para filtrar.
--
-- Versao 2 adiciona as colunas de forecast. A versao 1 (sem forecast) continua
-- disponivel para consumidores antigos ate a data de deprecacao (ver yml).
-- =============================================================================

with realizado as (

    select mes_competencia as mes_referencia, conta_id, centro_custo_id, valor_brl
    from {{ ref('fct_dre_gerencial') }}

),

orcado as (

    select mes_referencia, conta_id, centro_custo_id, valor_brl, ano_fiscal
    from {{ ref('fct_planejamento') }}
    where cenario = 'ORCAMENTO'

),

forecast_vigente as (

    select p.mes_referencia, p.conta_id, p.centro_custo_id, p.valor_brl, p.versao_id
    from {{ ref('fct_planejamento') }} as p
    inner join {{ ref('dim_versao_planejamento') }} as v
        on p.versao_id = v.versao_id
    where v.is_forecast_vigente

),

anos_orcados as (

    select distinct ano_fiscal from orcado

),

ultimo_mes_fechado as (

    select max(mes_referencia) as mes from realizado

),

uniao as (

    select mes_referencia, conta_id, centro_custo_id,
           valor_brl as realizado, 0 as orcado, 0 as forecast
    from realizado
    where year(mes_referencia) in (select ano_fiscal from anos_orcados)

    union all

    select mes_referencia, conta_id, centro_custo_id, 0, valor_brl, 0
    from orcado

    union all

    select mes_referencia, conta_id, centro_custo_id, 0, 0, valor_brl
    from forecast_vigente

),

agregado as (

    select
        mes_referencia,
        conta_id,
        centro_custo_id,
        sum(realizado)  as realizado_brl,
        sum(orcado)     as orcado_brl,
        sum(forecast)   as forecast_brl
    from uniao
    group by all

),

versao_forecast_por_ano as (

    select ano_fiscal, versao_id
    from {{ ref('dim_versao_planejamento') }}
    where is_forecast_vigente

),

enriquecido as (

    select
        a.*,
        year(a.mes_referencia)                                  as ano_fiscal,
        a.mes_referencia <= (select mes from ultimo_mes_fechado) as mes_fechado,
        c.linha_dre_id,
        cc.unidade_negocio_id,
        vf.versao_id                                            as forecast_versao_id
    from agregado as a
    inner join {{ ref('dim_conta') }} as c
        on a.conta_id = c.conta_id
    inner join {{ ref('dim_centro_custo') }} as cc
        on a.centro_custo_id = cc.centro_custo_id
    left join versao_forecast_por_ano as vf
        on year(a.mes_referencia) = vf.ano_fiscal

)

select
    cast({{ dbt_utils.generate_surrogate_key(['mes_referencia', 'conta_id', 'centro_custo_id']) }} as varchar)
                                                                    as ovr_sk,
    cast(mes_referencia as date)                                    as mes_referencia,
    cast(ano_fiscal as integer)                                     as ano_fiscal,
    cast(conta_id as varchar)                                       as conta_id,
    cast(centro_custo_id as varchar)                                as centro_custo_id,
    cast(unidade_negocio_id as varchar)                             as unidade_negocio_id,
    cast(linha_dre_id as varchar)                                   as linha_dre_id,
    cast(mes_fechado as boolean)                                    as mes_fechado,
    {{ moeda('realizado_brl') }}                                    as realizado_brl,
    {{ moeda('orcado_brl') }}                                       as orcado_brl,
    cast(case when mes_fechado then realizado_brl - orcado_brl end as decimal(18, 2))
                                                                    as variacao_orcado_brl,
    cast(case when mes_fechado then {{ divisao_segura('realizado_brl - orcado_brl', 'orcado_brl') }} end
         as double)                                                 as variacao_orcado_pct,
    cast(case when mes_fechado then realizado_brl - orcado_brl >= 0 end as boolean)
                                                                    as is_favoravel_orcado,
    cast(forecast_versao_id as varchar)                             as forecast_versao_id,
    {{ moeda('forecast_brl') }}                                     as forecast_brl,
    cast(case when mes_fechado then realizado_brl - forecast_brl end as decimal(18, 2))
                                                                    as variacao_forecast_brl,
    cast(case when mes_fechado then {{ divisao_segura('realizado_brl - forecast_brl', 'forecast_brl') }} end
         as double)                                                 as variacao_forecast_pct
from enriquecido

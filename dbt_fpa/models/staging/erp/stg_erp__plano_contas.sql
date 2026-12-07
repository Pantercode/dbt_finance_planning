-- =============================================================================
-- stg_erp__plano_contas
-- Grao: uma linha por conta contabil.
-- Limpeza: trim, padronizacao de caixa e derivacao do codigo compacto (sem
-- pontos), usado para casar com o sistema de planejamento.
-- =============================================================================

with origem as (

    select * from {{ source('erp', 'plano_contas') }}

),

tratado as (

    select
        trim(conta_id)                              as conta_id,
        replace(trim(conta_id), '.', '')            as conta_codigo_compacto,
        trim(conta_descricao)                       as conta_descricao,
        upper(trim(natureza))                       as natureza,
        upper(trim(grupo_contabil))                 as grupo_contabil,
        trim(conta_sintetica)                       as conta_sintetica,
        cast(aceita_lancamento as boolean)          as aceita_lancamento,
        cast(ativa as boolean)                      as ativa
    from origem

)

select
    *,
    grupo_contabil in ('RECEITA', 'DEDUCAO', 'CUSTO', 'DESPESA', 'FINANCEIRO', 'TRIBUTO')
        as conta_de_resultado
from tratado

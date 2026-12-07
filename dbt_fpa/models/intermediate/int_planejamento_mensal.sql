-- =============================================================================
-- int_planejamento_mensal
-- Grao: versao x mes x conta x centro de custo (somente versoes APROVADAS).
--
-- Regras de negocio:
--   1. Versoes em RASCUNHO nunca chegam aos marts (simulacoes nao aprovadas).
--   2. Traduz o codigo compacto da conta ("3101") para o conta_id do ERP
--      ("3.1.01"). Um codigo sem correspondencia gera conta_id nulo, o que e
--      barrado pelo teste not_null no mart fct_planejamento (falha alta e clara
--      em vez de perder valores silenciosamente).
--   3. Converte o valor "natural" (positivo na natureza da conta) para a
--      convencao de sinais da DRE: receitas +, custos e despesas -.
-- =============================================================================

with valores as (

    select * from {{ ref('stg_plan__valores') }}

),

versoes as (

    select *
    from {{ ref('stg_plan__versoes') }}
    where status = 'APROVADO'

),

contas as (

    select conta_id, conta_codigo_compacto, natureza
    from {{ ref('stg_erp__plano_contas') }}

),

centros_custo as (

    select centro_custo_id, unidade_negocio_id
    from {{ ref('stg_erp__centros_custo') }}

)

select
    v.versao_id,
    vs.cenario,
    vs.ano_fiscal,
    vs.mes_corte,
    v.mes_referencia,
    ct.conta_id,
    v.centro_custo_id,
    cc.unidade_negocio_id,
    {{ moeda(valor_natural_para_dre('ct.natureza', 'v.valor_natural')) }} as valor_brl
from valores as v
inner join versoes as vs
    on v.versao_id = vs.versao_id
left join contas as ct
    on v.conta_codigo_compacto = ct.conta_codigo_compacto
left join centros_custo as cc
    on v.centro_custo_id = cc.centro_custo_id

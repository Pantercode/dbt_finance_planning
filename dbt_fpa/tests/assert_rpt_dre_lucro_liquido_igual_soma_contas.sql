-- =============================================================================
-- Teste singular: assert_rpt_dre_lucro_liquido_igual_soma_contas
--
-- A linha LUCRO_LIQUIDO do relatorio (calculada pela composicao de subtotais)
-- deve ser igual a soma de TODAS as contas de resultado do mes no fato da DRE.
-- Se nao for, alguma linha analitica esta fora da composicao do lucro liquido
-- (erro no seed composicao_dre) ou alguma conta esta sem de-para.
-- =============================================================================

with relatorio as (

    select mes_referencia, valor_brl
    from {{ ref('rpt_dre_gerencial') }}
    where cenario = 'REALIZADO'
      and linha_dre_id = 'LUCRO_LIQUIDO'

),

fato as (

    select mes_competencia as mes_referencia, sum(valor_brl) as valor_brl
    from {{ ref('fct_dre_gerencial') }}
    group by 1

)

select
    coalesce(r.mes_referencia, f.mes_referencia) as mes_referencia,
    r.valor_brl as lucro_liquido_relatorio,
    f.valor_brl as soma_contas_resultado
from relatorio as r
full outer join fato as f
    on r.mes_referencia = f.mes_referencia
where abs(coalesce(r.valor_brl, 0) - coalesce(f.valor_brl, 0)) > 0.01

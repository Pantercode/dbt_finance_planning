-- =============================================================================
-- dim_conta
-- Grao: uma conta contabil, enriquecida com a linha da DRE gerencial (de-para
-- mantido pelo FP&A no seed de_para_conta_dre). Contas patrimoniais ficam com
-- linha_dre_id nula.
-- =============================================================================

with contas as (

    select * from {{ ref('stg_erp__plano_contas') }}

),

de_para as (

    select * from {{ ref('de_para_conta_dre') }}

),

estrutura as (

    select * from {{ ref('estrutura_dre') }}

)

select
    c.conta_id,
    c.conta_descricao,
    c.natureza,
    c.grupo_contabil,
    c.conta_sintetica,
    c.conta_de_resultado,
    dp.linha_dre_id,
    e.descricao                     as linha_dre_descricao,
    e.ordem                         as linha_dre_ordem
from contas as c
left join de_para as dp
    on c.conta_id = dp.conta_id
left join estrutura as e
    on dp.linha_dre_id = e.linha_dre_id

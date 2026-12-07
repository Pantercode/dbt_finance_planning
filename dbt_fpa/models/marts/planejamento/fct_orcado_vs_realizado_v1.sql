-- =============================================================================
-- fct_orcado_vs_realizado (versao 1 - DEPRECIADA)
-- Mantida para consumidores que ainda nao migraram para a v2. Derivada da v2
-- para que as duas nunca divirjam: a v1 e um subconjunto de colunas da v2.
-- Data de deprecacao definida no yml (deprecation_date).
-- =============================================================================

select
    ovr_sk,
    mes_referencia,
    ano_fiscal,
    conta_id,
    centro_custo_id,
    unidade_negocio_id,
    linha_dre_id,
    mes_fechado,
    realizado_brl,
    orcado_brl,
    variacao_orcado_brl,
    variacao_orcado_pct,
    is_favoravel_orcado
from {{ ref('fct_orcado_vs_realizado', v=2) }}

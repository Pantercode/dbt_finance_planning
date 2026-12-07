-- =============================================================================
-- stg_erp__lancamentos
-- Grao: uma linha por linha de lancamento contabil (lancamento_id + linha).
--
-- Regras desta camada (apenas tecnicas, sem regra de negocio):
--   * tipagem explicita;
--   * flag is_cancelado (o filtro e aplicado na camada intermediate, para que a
--     staging continue sendo um espelho fiel da origem e auditavel);
--   * colunas de linhagem: arquivo de origem e particao de carga.
-- =============================================================================

with origem as (

    select * from {{ source('erp', 'lancamentos') }}

)

select
    lancamento_id || '-' || cast(linha as varchar)     as lancamento_linha_id,
    lancamento_id,
    cast(linha as integer)                              as linha,
    cast(data_lancamento as date)                       as data_lancamento,
    cast(data_competencia as date)                      as data_competencia,
    trim(conta_id)                                      as conta_id,
    upper(trim(centro_custo_id))                        as centro_custo_id,
    upper(trim(tipo_movimento))                         as tipo_movimento,
    cast(valor as decimal(18, 2))                       as valor_original,
    upper(trim(moeda))                                  as moeda,
    nullif(trim(documento_origem), '')                  as documento_origem,
    upper(trim(origem))                                 as origem_lancamento,
    trim(historico)                                     as historico,
    upper(trim(status))                                 as status,
    upper(trim(status)) = 'CANCELADO'                   as is_cancelado,
    cast(_carregado_em as timestamp)                    as carregado_em,
    cast(ano_mes as varchar)                            as particao_ano_mes,
    filename                                            as arquivo_origem
from origem

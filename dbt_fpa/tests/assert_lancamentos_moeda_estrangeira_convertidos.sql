-- =============================================================================
-- Teste singular: assert_lancamentos_moeda_estrangeira_convertidos
--
-- Todo lancamento em moeda estrangeira precisa ter encontrado uma cotacao
-- (taxa diferente de 1 e plausivel). Se o arquivo de cambio atrasar, o ASOF
-- JOIN usaria uma cotacao antiga ou nenhuma; este teste detecta os dois casos
-- verificando que a cotacao usada tem no maximo 5 dias de defasagem.
-- =============================================================================

with lancamentos_me as (

    select lancamento_linha_id, data_competencia, moeda, taxa_cambio
    from {{ ref('fct_lancamentos_contabeis') }}
    where moeda <> 'BRL'

),

cotacoes as (

    select moeda, data_cotacao from {{ ref('stg_mkt__cambio') }}

)

select l.*
from lancamentos_me as l
where l.taxa_cambio is null
   or l.taxa_cambio = 1
   or not exists (
        select 1 from cotacoes as c
        where c.moeda = l.moeda
          and c.data_cotacao between l.data_competencia - interval 5 day and l.data_competencia
   )

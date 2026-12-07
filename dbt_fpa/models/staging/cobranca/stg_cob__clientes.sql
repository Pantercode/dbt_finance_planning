-- =============================================================================
-- stg_cob__clientes
-- Grao: uma linha por cliente.
-- Limpeza: espacos repetidos na razao social, UF em maiusculas, rating ausente
-- tratado como 'NR' (nao classificado) para nao perder clientes nas analises.
-- CNPJ: a origem mistura o formato com mascara (00.000.000/0001-00) e o formato
-- so com digitos. Aqui ele vira sempre 14 posicoes sem mascara, em maiusculas
-- (o CNPJ alfanumerico da Receita usa letras A-Z nas 12 primeiras posicoes).
-- A validade dos digitos verificadores e testada pelo teste generico cnpj_valido.
-- =============================================================================

with origem as (

    select * from {{ source('cobranca', 'clientes') }}

)

select
    trim(cliente_id)                                            as cliente_id,
    regexp_replace(upper(cnpj), '[^0-9A-Z]', '', 'g')           as cnpj,
    regexp_replace(trim(razao_social), '\s+', ' ', 'g')         as razao_social,
    upper(trim(segmento))                                       as segmento,
    upper(trim(uf))                                             as uf,
    coalesce(nullif(upper(trim(rating_credito)), ''), 'NR')     as rating_credito,
    cast(limite_credito as decimal(18, 2))                      as limite_credito,
    cast(prazo_padrao_dias as integer)                          as prazo_padrao_dias,
    cast(data_cadastro as date)                                 as data_cadastro
from origem

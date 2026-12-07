{#
    generate_schema_name
    --------------------
    Sobrescreve o comportamento padrao do dbt, que concatena o schema do target
    com o schema customizado (ex.: "main_marts").

    Aqui cada ambiente ja vive em um ARQUIVO DuckDB separado (fpa_dev, fpa_audit,
    fpa_prod), entao nao ha risco de colisao entre ambientes. Por isso usamos o
    nome do schema customizado diretamente ("marts", "staging", ...). Isso deixa
    os nomes identicos entre audit e prod, condicao necessaria para que a etapa
    PUBLISH copie tabela a tabela sem traducao de nomes.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema | trim }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

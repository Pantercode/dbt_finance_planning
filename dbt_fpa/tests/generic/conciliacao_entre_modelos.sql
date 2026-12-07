{#
    Teste generico: conciliacao_entre_modelos
    -----------------------------------------
    Compara a soma de uma coluna do modelo testado com a soma de uma coluna de
    outro modelo, por chave de agrupamento. Falha nos grupos cuja diferenca
    absoluta excede a tolerancia (var tolerancia_conciliacao_brl).

    E a forma declarativa de escrever "o relatorio X fecha com o razao Y", que e
    o tipo de garantia que um time de FP&A precisa antes de publicar numeros.

    Parametros:
      coluna_comparacao  coluna somada no outro modelo
      modelo_comparacao  ref() do outro modelo
      agrupar_por        lista de colunas (mesmo nome nos dois modelos)
      filtro             (opcional) where aplicado ao modelo testado
      filtro_comparacao  (opcional) where aplicado ao outro modelo
#}
{% test conciliacao_entre_modelos(
        model, column_name, modelo_comparacao, coluna_comparacao, agrupar_por,
        filtro=none, filtro_comparacao=none) %}

    {% set tolerancia = var('tolerancia_conciliacao_brl', 1.0) %}
    {% set chaves = agrupar_por | join(', ') %}

    with origem as (
        select {{ chaves }}, sum({{ column_name }}) as valor_origem
        from {{ model }}
        {% if filtro %}where {{ filtro }}{% endif %}
        group by {{ chaves }}
    ),

    comparacao as (
        select {{ chaves }}, sum({{ coluna_comparacao }}) as valor_comparacao
        from {{ modelo_comparacao }}
        {% if filtro_comparacao %}where {{ filtro_comparacao }}{% endif %}
        group by {{ chaves }}
    )

    select
        {% for c in agrupar_por %}coalesce(o.{{ c }}, c.{{ c }}) as {{ c }},{% endfor %}
        coalesce(o.valor_origem, 0) as valor_origem,
        coalesce(c.valor_comparacao, 0) as valor_comparacao,
        coalesce(o.valor_origem, 0) - coalesce(c.valor_comparacao, 0) as diferenca
    from origem as o
    full outer join comparacao as c
        on {% for col in agrupar_por %}o.{{ col }} = c.{{ col }}{% if not loop.last %} and {% endif %}{% endfor %}
    where abs(coalesce(o.valor_origem, 0) - coalesce(c.valor_comparacao, 0)) > {{ tolerancia }}
{% endtest %}

{#
    Macros de apoio ao dominio financeiro.
    Centralizar estas regras evita que cada modelo reimplemente (e diverja) a
    convencao de sinais, o arredondamento monetario e o calculo de variacoes.
#}


{#
    valor_dre(tipo_movimento, valor)
    Converte um movimento contabil (debito/credito, sempre positivo) para a
    convencao de sinais da DRE gerencial:
        credito -> positivo (aumenta o resultado: receitas)
        debito  -> negativo (reduz o resultado: custos e despesas)
    Com essa convencao, qualquer subtotal da DRE e uma SOMA simples, e uma
    variacao "realizado - orcado" positiva e sempre favoravel.
#}
{% macro valor_dre(tipo_movimento, valor) -%}
    case when {{ tipo_movimento }} = 'C' then {{ valor }} else -{{ valor }} end
{%- endmacro %}


{#
    valor_natural_para_dre(natureza, valor)
    O sistema de planejamento exporta valores "naturais" (sempre positivos na
    natureza da conta: receita positiva, despesa positiva). Esta macro aplica a
    mesma convencao de sinais da DRE usada no realizado.
#}
{% macro valor_natural_para_dre(natureza, valor) -%}
    case when {{ natureza }} = 'C' then {{ valor }} else -{{ valor }} end
{%- endmacro %}


{# Arredondamento monetario padrao: decimal(18,2). #}
{% macro moeda(expressao) -%}
    cast(round({{ expressao }}, 2) as decimal(18, 2))
{%- endmacro %}


{#
    divisao_segura(numerador, denominador)
    Evita divisao por zero e retorna double. Usada em percentuais (AV, AH,
    variacao %, margens) em que o denominador pode ser zero.
#}
{% macro divisao_segura(numerador, denominador) -%}
    case
        when {{ denominador }} is null or {{ denominador }} = 0 then null
        else cast({{ numerador }} as double) / abs(cast({{ denominador }} as double))
    end
{%- endmacro %}

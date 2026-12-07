{#
    Teste generico: cnpj_valido
    ---------------------------
    Recalcula os dois digitos verificadores (DV) de cada CNPJ e retorna as linhas
    em que eles nao conferem. O teste falha se houver linhas.

    Regra (modulo 11), para as 12 primeiras posicoes (raiz + filial):
      DV1 = 11 - (soma(valor_i x peso_i) mod 11), com pesos 5,4,3,2,9,8,7,6,5,4,3,2
      DV2 = mesmo calculo sobre as 12 posicoes + DV1, com pesos 6,5,4,3,2,9,8,7,6,5,4,3,2
      Se o resto for 0 ou 1, o DV e 0.

    O valor de cada posicao e ascii(caractere) - 48. Para digitos isso da 0 a 9;
    para letras (A = 17 ... Z = 42) atende o CNPJ alfanumerico da Receita Federal
    (IN RFB 2.229/2024), entao o mesmo teste serve aos dois formatos.

    Tambem reprova: tamanho diferente de 14, caracteres fora de 0-9/A-Z, DVs nao
    numericos e sequencias repetidas (00000000000000, 11111111111111...), que
    passam no calculo mas nao sao CNPJs validos.

    A coluna deve chegar sem mascara (a staging remove pontos, barra e hifen).
    Valores nulos sao ignorados: use not_null quando a coluna for obrigatoria.

    Exemplo (em um .yml):
        columns:
          - name: cnpj
            data_tests: [cnpj_valido]
#}
{% test cnpj_valido(model, column_name) %}

{%- set pesos_dv1 = [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2] -%}
{%- set pesos_dv2 = [6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2] -%}

with valores as (

    select
        {{ column_name }} as cnpj
    from {{ model }}
    where {{ column_name }} is not null

),

formato as (

    select
        cnpj,
        length(cnpj) = 14
            and regexp_full_match(cnpj, '[0-9A-Z]{12}[0-9]{2}')
            and cnpj <> repeat(substr(cnpj, 1, 1), 14)       as formato_ok
    from valores

),

somas as (

    select
        cnpj,
        formato_ok,
        (
            {%- for peso in pesos_dv1 %}
            {% if not loop.first %}+ {% endif %}(ascii(substr(cnpj, {{ loop.index }}, 1)) - 48) * {{ peso }}
            {%- endfor %}
        ) % 11 as resto_dv1
    from formato
    where formato_ok

),

dv1 as (

    select
        cnpj,
        case when resto_dv1 < 2 then 0 else 11 - resto_dv1 end as dv1_calculado
    from somas

),

dv2 as (

    select
        cnpj,
        dv1_calculado,
        (
            {%- for peso in pesos_dv2 %}
            {% if not loop.first %}+ {% endif -%}
            {%- if loop.last -%}
            dv1_calculado * {{ peso }}
            {%- else -%}
            (ascii(substr(cnpj, {{ loop.index }}, 1)) - 48) * {{ peso }}
            {%- endif -%}
            {%- endfor %}
        ) % 11 as resto_dv2
    from dv1

),

calculado as (

    select
        cnpj,
        cast(dv1_calculado as varchar)
            || cast(case when resto_dv2 < 2 then 0 else 11 - resto_dv2 end as varchar) as dvs_calculados
    from dv2

)

select cnpj, 'formato invalido' as motivo
from formato
where not formato_ok

union all

select cnpj, 'digitos verificadores ' || substr(cnpj, 13, 2) || ' diferentes de ' || dvs_calculados as motivo
from calculado
where substr(cnpj, 13, 2) <> dvs_calculados

{% endtest %}

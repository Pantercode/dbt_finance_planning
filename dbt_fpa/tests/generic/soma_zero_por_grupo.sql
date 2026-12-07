{#
    Teste generico: soma_zero_por_grupo
    -----------------------------------
    Verifica que, para cada grupo, a soma da coluna e zero (dentro de uma
    tolerancia). Uso classico em contabilidade: partidas dobradas, em que a soma
    de debitos (+) e creditos (-) de cada lancamento deve ser zero.

    Exemplo (em um .yml):
        columns:
          - name: valor_movimento_assinado_brl
            data_tests:
              - soma_zero_por_grupo:
                  arguments:
                    agrupar_por: ["lancamento_id"]
                    tolerancia: 0.01

    Retorna os grupos desbalanceados (o teste falha se houver linhas).
#}
{% test soma_zero_por_grupo(model, column_name, agrupar_por, tolerancia=0.01) %}
    select
        {{ agrupar_por | join(', ') }},
        sum({{ column_name }}) as soma
    from {{ model }}
    group by {{ agrupar_por | join(', ') }}
    having abs(sum({{ column_name }})) > {{ tolerancia }}
{% endtest %}

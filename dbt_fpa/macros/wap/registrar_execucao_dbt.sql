{#
    registrar_execucao_dbt(results)
    --------------------------------
    Hook on-run-end. Grava, no schema _wap do banco do target corrente, um
    resumo de cada invocacao do dbt: comando, target, quantidade de nos por
    status e o invocation_id.

    Para que serve:
      * Observabilidade: historico de execucoes consultavel por SQL.
      * Auditoria: a etapa AUDIT do Write-Audit-Publish usa esta tabela para
        confirmar que nao houve falhas de teste no banco de auditoria desde a
        ultima publicacao.

    Observacao: hooks on-run-end rodam mesmo quando ha falhas, o que e
    exatamente o que queremos registrar.
#}
{% macro registrar_execucao_dbt(results) %}
    {% if not execute %}{{ return('') }}{% endif %}
    {% if flags.WHICH not in ['build', 'run', 'test', 'seed', 'snapshot'] %}{{ return('') }}{% endif %}

    {% set contagem = {'success': 0, 'pass': 0, 'error': 0, 'fail': 0, 'warn': 0, 'skipped': 0} %}
    {% for resultado in results %}
        {% set status = resultado.status | string | lower %}
        {% if status in contagem %}
            {% do contagem.update({status: contagem[status] + 1}) %}
        {% endif %}
    {% endfor %}

    {% set sql %}
        create schema if not exists _wap;
        create table if not exists _wap.dbt_execucoes (
            invocation_id   varchar,
            comando         varchar,
            target          varchar,
            executado_em    timestamp,
            qtd_sucesso     integer,
            qtd_erro        integer,
            qtd_falha       integer,
            qtd_alerta      integer,
            qtd_ignorado    integer
        );
        insert into _wap.dbt_execucoes values (
            '{{ invocation_id }}',
            '{{ flags.WHICH }}',
            '{{ target.name }}',
            current_timestamp,
            {{ contagem['success'] + contagem['pass'] }},
            {{ contagem['error'] }},
            {{ contagem['fail'] }},
            {{ contagem['warn'] }},
            {{ contagem['skipped'] }}
        );
    {% endset %}
    {{ return(sql) }}
{% endmacro %}

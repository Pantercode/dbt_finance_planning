{#
    wap_publicar(run_id=none, caminho_auditoria=none, simular=false)
    ---------------------------------------------------------------
    Etapa PUBLISH do padrao Write-Audit-Publish.

    Pre-condicoes verificadas (a publicacao e abortada se qualquer uma falhar):
      1. O comando roda contra o target "prod".
      2. Existe, no banco de auditoria, um registro em _wap.auditorias com
         status = 'APROVADO' (para o run_id informado ou, se omitido, o mais
         recente).
      3. A "impressao digital" (quantidade de linhas + hash agregado do conteudo)
         de CADA tabela registrada na auditoria e identica a impressao digital
         atual da tabela no banco de auditoria. Isso garante que o que sera
         publicado e exatamente o que foi auditado: se alguem rodar o dbt de novo
         no audit depois da auditoria, a publicacao e bloqueada.

    Publicacao:
      * Anexa (ATTACH) o banco de auditoria em modo somente leitura.
      * Dentro de UMA transacao: para cada tabela auditada, recria a tabela em
        producao com o DDL original (preservando NOT NULL / PRIMARY KEY definidos
        pelos contratos) e copia os dados. Leitores de producao veem o estado
        anterior ou o novo, nunca um estado intermediario.
      * Registra a publicacao em _wap.publicacoes no banco de producao.

    Uso:
      dbt run-operation wap_publicar --target prod
      dbt run-operation wap_publicar --target prod --args '{run_id: manual__2026-12-01}'
      dbt run-operation wap_publicar --target prod --args '{simular: true}'
#}
{% macro wap_publicar(run_id=none, caminho_auditoria=none, simular=false) %}

    {% if target.name != 'prod' %}
        {{ exceptions.raise_compiler_error(
            "wap_publicar deve rodar com --target prod (target atual: " ~ target.name ~ ")") }}
    {% endif %}

    {% set caminho_auditoria = caminho_auditoria
        or env_var('FPA_WAREHOUSE_DIR', '../warehouse') ~ '/fpa_audit.duckdb' %}
    {% set esquemas = var('wap_esquemas_publicados') %}

    {# ----------------------------------------------------------------- #}
    {# 1. Anexa o banco de auditoria (somente leitura)                    #}
    {# ----------------------------------------------------------------- #}
    {% do run_query("detach database if exists wap_audit") %}
    {% do run_query("attach '" ~ caminho_auditoria ~ "' as wap_audit (read_only)") %}

    {# ----------------------------------------------------------------- #}
    {# 2. Localiza a auditoria aprovada                                   #}
    {# ----------------------------------------------------------------- #}
    {% set filtro_run = "and run_id = '" ~ run_id ~ "'" if run_id else "" %}
    {% set consulta_auditoria %}
        select run_id, cast(auditado_em as varchar) as auditado_em
        from wap_audit._wap.auditorias
        where status = 'APROVADO' {{ filtro_run }}
        order by auditado_em desc
        limit 1
    {% endset %}
    {% set auditoria = run_query(consulta_auditoria) %}
    {% if auditoria | length == 0 %}
        {% do run_query("detach database wap_audit") %}
        {{ exceptions.raise_compiler_error(
            "PUBLISH bloqueado: nenhuma auditoria APROVADA encontrada"
            ~ (" para run_id=" ~ run_id if run_id else "") ~ ".") }}
    {% endif %}
    {% set run_id_aprovado = auditoria.columns[0].values()[0] %}
    {{ log("[wap] auditoria aprovada encontrada: run_id=" ~ run_id_aprovado
           ~ " auditado_em=" ~ auditoria.columns[1].values()[0], info=true) }}

    {# ----------------------------------------------------------------- #}
    {# 3. Confere a impressao digital de cada tabela                      #}
    {# ----------------------------------------------------------------- #}
    {% set consulta_tabelas %}
        select esquema, tabela, linhas, impressao_digital
        from wap_audit._wap.auditoria_tabelas
        where run_id = '{{ run_id_aprovado }}'
        order by esquema, tabela
    {% endset %}
    {% set tabelas = run_query(consulta_tabelas) %}
    {% if tabelas | length == 0 %}
        {% do run_query("detach database wap_audit") %}
        {{ exceptions.raise_compiler_error("PUBLISH bloqueado: auditoria sem tabelas registradas.") }}
    {% endif %}

    {% set divergencias = [] %}
    {% for linha in tabelas.rows %}
        {% set atual = run_query(fpa_impressao_digital_sql('wap_audit', linha[0], linha[1])) %}
        {% set linhas_atual = atual.columns[0].values()[0] %}
        {% set hash_atual = atual.columns[1].values()[0] %}
        {% if (linhas_atual | int) != (linha[2] | int) or (hash_atual | string) != (linha[3] | string) %}
            {% do divergencias.append(linha[0] ~ '.' ~ linha[1]) %}
        {% endif %}
    {% endfor %}
    {% if divergencias | length > 0 %}
        {% do run_query("detach database wap_audit") %}
        {{ exceptions.raise_compiler_error(
            "PUBLISH bloqueado: tabelas alteradas depois da auditoria: " ~ divergencias | join(', ')
            ~ ". Rode a auditoria novamente.") }}
    {% endif %}
    {{ log("[wap] impressoes digitais conferidas: " ~ (tabelas | length) ~ " tabelas", info=true) }}

    {# ----------------------------------------------------------------- #}
    {# 4. Monta o script transacional de publicacao                       #}
    {# ----------------------------------------------------------------- #}
    {% set ddl_consulta %}
        select schema_name, table_name, sql
        from duckdb_tables()
        where database_name = 'wap_audit'
          and schema_name in ({% for e in esquemas %}'{{ e }}'{% if not loop.last %}, {% endif %}{% endfor %})
    {% endset %}
    {% set ddls = {} %}
    {% for linha in run_query(ddl_consulta).rows %}
        {% do ddls.update({linha[0] ~ '.' ~ linha[1]: linha[2]}) %}
    {% endfor %}

    {% set comandos = [] %}
    {% for e in esquemas %}
        {% do comandos.append('create schema if not exists ' ~ e) %}
    {% endfor %}
    {% for linha in tabelas.rows %}
        {% set nome = linha[0] ~ '.' ~ linha[1] %}
        {% do comandos.append('drop table if exists ' ~ nome) %}
        {# O DDL original contem as restricoes (NOT NULL, PRIMARY KEY) do contrato. #}
        {% do comandos.append(ddls[nome] | replace(';', '')) %}
        {% do comandos.append('insert into ' ~ nome ~ ' select * from wap_audit.' ~ nome) %}
    {% endfor %}
    {% do comandos.append("create schema if not exists _wap") %}
    {% do comandos.append(
        "create table if not exists _wap.publicacoes ("
        ~ "run_id varchar, publicado_em timestamp, qtd_tabelas integer, origem varchar)") %}
    {% do comandos.append(
        "insert into _wap.publicacoes values ('" ~ run_id_aprovado ~ "', current_timestamp, "
        ~ (tabelas | length) ~ ", '" ~ caminho_auditoria ~ "')") %}

    {% if simular %}
        {{ log("[wap] SIMULACAO - comandos que seriam executados:", info=true) }}
        {% for c in comandos %}{{ log("    " ~ c, info=true) }}{% endfor %}
        {% do run_query("detach database wap_audit") %}
        {{ return('') }}
    {% endif %}

    {# ----------------------------------------------------------------- #}
    {# 5. Executa tudo em uma unica transacao                             #}
    {# ----------------------------------------------------------------- #}
    {% do run_query("begin transaction") %}
    {% for c in comandos %}
        {% do run_query(c) %}
    {% endfor %}
    {% do run_query("commit") %}
    {% do run_query("detach database wap_audit") %}

    {{ log("[wap] PUBLISH concluido: run_id=" ~ run_id_aprovado ~ ", "
           ~ (tabelas | length) ~ " tabelas publicadas em " ~ target.path, info=true) }}
{% endmacro %}


{#
    fpa_impressao_digital_sql(banco, esquema, tabela)
    Retorna o SQL que calcula a impressao digital de uma tabela:
      - quantidade de linhas
      - bit_xor do hash de cada linha (independe da ordem fisica das linhas)
    A MESMA expressao e usada pelo script de auditoria em Python
    (quality/run_audit.py), garantindo comparabilidade.
#}
{% macro fpa_impressao_digital_sql(banco, esquema, tabela) -%}
    select count(*) as linhas, cast(coalesce(bit_xor(hash(t)), 0) as varchar) as impressao_digital
    from {{ banco }}.{{ esquema }}.{{ tabela }} as t
{%- endmacro %}

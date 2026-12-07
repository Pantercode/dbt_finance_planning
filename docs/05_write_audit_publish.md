# 05. Write-Audit-Publish (WAP)

## 1. O problema

O fluxo ingênuo `dbt run` seguido de `dbt test` tem um defeito: quando um teste
falha, os dados ruins **já estão** nas tabelas que os consumidores leem. Em finanças,
isso significa um painel de DRE com números que não fecham, visto pela diretoria
antes de alguém perceber.

O padrão **Write-Audit-Publish** separa três momentos:

| Etapa | O que acontece | Onde |
|---|---|---|
| **Write** | os dados são produzidos em uma área isolada, invisível aos consumidores | `fpa_audit.duckdb` |
| **Audit** | os dados são validados nessa área | testes dbt, Great Expectations |
| **Publish** | somente se a auditoria aprovar, os dados são promovidos para produção de forma atômica | `fpa_prod.duckdb` |

## 2. Implementação

```mermaid
flowchart LR
    subgraph W["WRITE"]
        B["dbt build --target audit<br/>(modelos + testes + unit tests)"]
    end
    subgraph A["AUDIT (quality/run_audit.py)"]
        A1["última execução dbt<br/>sem erros/falhas?"]
        A2["suítes Great Expectations<br/>(críticas e alertas)"]
        A3["impressão digital<br/>de cada tabela"]
        A4[("_wap.auditorias<br/>_wap.auditoria_tabelas")]
    end
    subgraph P["PUBLISH (macro wap_publicar)"]
        P1["auditoria APROVADA?"]
        P2["impressões digitais<br/>iguais às atuais?"]
        P3["BEGIN; recria tabelas;<br/>COMMIT"]
        P4[("_wap.publicacoes")]
    end
    B --> A1 --> A2 --> A3 --> A4 --> P1 --> P2 --> P3 --> P4
```

### 2.1 Write

`dbt build --target audit` materializa tudo em `fpa_audit.duckdb`. O `dbt build`
executa, em ordem de dependência, seeds, modelos, snapshots, data tests e unit tests.
Uma falha impede a construção dos modelos dependentes. O hook `on-run-end` registra
o resumo da execução em `_wap.dbt_execucoes`.

No Airflow, o Cosmos transforma cada nó em uma task (`dbt build --select <nó>`).

### 2.2 Audit

`quality/run_audit.py`:

1. Abre o banco de auditoria **em modo somente leitura** (a auditoria não pode
   alterar o que audita).
2. Verifica que a última execução do dbt registrada em `_wap.dbt_execucoes` terminou
   com zero erros e zero falhas.
3. Executa as suítes do Great Expectations (ver
   [08_qualidade_great_expectations.md](08_qualidade_great_expectations.md)).
   Expectativas `critica` reprovam; `alerta` apenas registram.
4. Calcula a **impressão digital** de cada tabela dos schemas publicáveis
   (`seeds`, `marts`, `reports`, `snapshots`, lista lida de `dbt_project.yml`):

   ```sql
   select count(*) as linhas,
          cast(coalesce(bit_xor(hash(t)), 0) as varchar) as impressao_digital
   from <schema>.<tabela> as t
   ```

   `hash(t)` é o hash da linha inteira; `bit_xor` agrega independentemente da ordem
   física. Qualquer alteração de valor, inclusão ou exclusão de linha muda o resultado.
5. Reabre o banco em modo escrita apenas para registrar o resultado em
   `_wap.auditorias` (status e motivos) e, se aprovado, as impressões digitais em
   `_wap.auditoria_tabelas`.
6. Grava relatórios JSON e Markdown em `warehouse/relatorios_auditoria/`.
7. Termina com código 0 (APROVADO) ou 1 (REPROVADO). No Airflow, código 1 falha a
   task e impede a publicação.

### 2.3 Publish

A macro `wap_publicar` (`dbt_fpa/macros/wap/wap_publicar.sql`) roda com
`dbt run-operation wap_publicar --target prod`:

1. Recusa qualquer target diferente de `prod`.
2. Anexa o banco de auditoria: `ATTACH '.../fpa_audit.duckdb' AS wap_audit (READ_ONLY)`.
3. Busca a auditoria `APROVADO` do `run_id` informado (ou a mais recente).
4. **Recalcula a impressão digital de cada tabela auditada** e compara com a
   registrada. Se alguém rodou o dbt de novo depois da auditoria, a publicação é
   bloqueada com a lista de tabelas alteradas.
5. Monta o script de publicação usando o **DDL original** de cada tabela
   (`duckdb_tables().sql`), o que preserva no ambiente de produção as constraints
   `NOT NULL`, `PRIMARY KEY` e `CHECK` criadas pelos contratos.
6. Executa tudo em **uma transação**: `BEGIN`, `DROP` e `CREATE` de cada tabela,
   `INSERT ... SELECT` a partir do banco de auditoria, registro em `_wap.publicacoes`,
   `COMMIT`. Um leitor de produção vê o estado anterior ou o novo, nunca uma mistura.

Opções:

```bash
# publica a auditoria aprovada mais recente
dbt run-operation wap_publicar --target prod

# publica uma auditoria específica
dbt run-operation wap_publicar --target prod --args "{run_id: 'manual__2026-12-01'}"

# mostra os comandos sem executar
dbt run-operation wap_publicar --target prod --args "{simular: true}"
```

## 3. Garantias

| Situação | Resultado |
|---|---|
| Teste dbt falha no WRITE | modelos dependentes não são construídos; Airflow para antes do AUDIT |
| Contrato violado | modelo não é materializado; idem |
| Expectativa crítica do GX falha | auditoria `REPROVADO`; task falha; nada é publicado |
| Expectativa de alerta falha | registrada no relatório; publicação segue |
| Alguém roda o dbt no audit entre AUDIT e PUBLISH | impressão digital diverge; publicação bloqueada |
| Publicação falha no meio | transação desfeita; produção intacta |
| Tentativa de publicar a partir de dev ou audit | macro recusa (target diferente de prod) |

## 4. Como ver o portão funcionando

### 4.1 Bloqueio por alteração depois da auditoria

```bash
make write
make audit                       # APROVADO
cd dbt_fpa && dbt run --select rpt_aging_resumo --target audit && cd ..
make publish                     # bloqueado: "tabelas alteradas depois da auditoria"
```

> Observação: no exemplo, a reexecução gera os mesmos dados, mas o snapshot ou
> qualquer mudança de conteúdo altera a impressão digital. Para forçar a divergência,
> altere um valor manualmente:
> `update reports.rpt_aging_resumo set qtd_titulos = qtd_titulos + 1 where faixa_ordem = 1;`

### 4.2 Reprovação pelo Great Expectations

Em `quality/expectativas/rpt_dre_margens.yml`, reduza o limite superior da margem
bruta para `0.20` e rode `make audit`. A auditoria fica `REPROVADO`, o relatório
mostra a expectativa e `make publish` recusa: "nenhuma auditoria APROVADA encontrada".

### 4.3 Rastreabilidade

```sql
-- no banco de auditoria
select * from _wap.dbt_execucoes order by executado_em desc;
select * from _wap.auditorias order by auditado_em desc;
select * from _wap.auditoria_tabelas where run_id = '<run_id>';

-- no banco de produção
select * from _wap.publicacoes order by publicado_em desc;
```

## 5. Limitações conhecidas

* A publicação copia os dados (não troca ponteiros). Para os volumes deste projeto
  leva poucos segundos; para centenas de GB, a alternativa seria troca de arquivo ou
  formatos de tabela com branches (Iceberg, Nessie, lakeFS).
* Views de staging e intermediate não são publicadas: produção expõe apenas
  seeds, marts, reports e snapshots.
* O hook de execuções registra o resultado da última invocação; com o Cosmos, cada
  task é uma invocação. Por isso a DAG também depende da ordem das tasks: o AUDIT só
  roda se todo o TaskGroup do WRITE terminar com sucesso.

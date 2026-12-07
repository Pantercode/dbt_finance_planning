# 04. Data contracts

Um data contract é um acordo explícito entre quem produz e quem consome um conjunto
de dados: quais colunas existem, com que tipos, o que significam, quais regras de
qualidade valem, com que frequência os dados chegam e como mudanças são comunicadas.

Este projeto implementa contratos em **duas camadas complementares**.

| Camada | Formato | Quem verifica | Quando | O que garante |
|---|---|---|---|---|
| Técnica | `contract.enforced` no YAML do dbt | o próprio dbt | antes de materializar cada modelo | nomes, tipos, NOT NULL, PRIMARY KEY, CHECK |
| Negócio | ODCS v3 (`contracts/odcs/*.odcs.yaml`) | `scripts/check_odcs_contracts.py` | antes da etapa WRITE (Airflow e CI) | semântica, SLA, responsáveis, qualidade, política de mudança |

## 1. Contratos do dbt

Todos os marts com `access: public` têm:

```yaml
config:
  contract:
    enforced: true
columns:
  - name: dre_sk
    data_type: varchar
    constraints:
      - type: not_null
      - type: primary_key
```

Como funciona:

1. Antes de criar a tabela, o dbt compara as colunas e tipos que o SQL produz com os
   declarados no YAML. Qualquer diferença (coluna faltando, sobrando ou com outro
   tipo) **interrompe o build** daquele modelo e de todos os seus dependentes.
2. As constraints são criadas fisicamente no DuckDB (`NOT NULL`, `PRIMARY KEY`,
   `CHECK`). Um valor nulo ou duplicado é rejeitado pelo próprio banco.
3. Por isso os modelos com contrato fazem `cast` explícito em todas as colunas do
   `select` final: o tipo deixa de depender de inferência.

Exemplo de constraint `check` (em `fct_aging_carteira`):

```yaml
- name: saldo_aberto
  data_type: decimal(18,2)
  constraints:
    - type: not_null
    - type: check
      expression: "saldo_aberto > 0"
```

Modelos com contrato aplicado: `dim_calendario`, `dim_conta`, `dim_centro_custo`,
`dim_cliente`, `dim_versao_planejamento`, `fct_lancamentos_contabeis`,
`fct_dre_gerencial`, `fct_planejamento`, `fct_orcado_vs_realizado` (v1 e v2),
`fct_acuracia_forecast` e `fct_aging_carteira`.

### Como testar a proteção

Mude o tipo de uma coluna no SQL de `fct_dre_gerencial` (por exemplo, retire o
`cast(... as bigint)` de `qtd_lancamentos`) e rode:

```bash
dbt build --select fct_dre_gerencial --target dev
```

O dbt falha com "This model has an enforced contract that failed" e lista a
divergência.

## 2. Grupos e níveis de acesso

| Grupo | Dono | Modelos |
|---|---|---|
| `fpa` | Time de FP&A | financeiro, planejamento, calendário, semântica, reports, intermediate |
| `credito_cobranca` | Time de Crédito e Cobrança | `dim_cliente`, `fct_aging_carteira` |

| Acesso | Quem pode referenciar | Usado em |
|---|---|---|
| `public` | qualquer projeto (dbt Mesh) e consumidores externos | marts e reports |
| `protected` | modelos deste projeto | staging e intermediate |

## 3. Versionamento de modelos

Mudanças incompatíveis em um modelo público não podem quebrar consumidores. O dbt
permite manter duas versões em paralelo:

```yaml
- name: fct_orcado_vs_realizado
  latest_version: 2
  versions:
    - v: 2
    - v: 1
      deprecation_date: 2027-06-30
      columns:
        - include: all
          exclude: [forecast_versao_id, forecast_brl, variacao_forecast_brl, variacao_forecast_pct]
```

* `ref('fct_orcado_vs_realizado')` resolve para a v2 (última).
* Consumidores antigos podem fixar `ref('fct_orcado_vs_realizado', v=1)`.
* A v1 é **derivada da v2** (`select` de um subconjunto de colunas), para que as duas
  versões nunca divirjam nos números.
* Após `deprecation_date`, o dbt emite aviso para quem ainda referencia a v1.
* Fisicamente: `marts.fct_orcado_vs_realizado_v1` e `marts.fct_orcado_vs_realizado_v2`.

## 4. Contratos ODCS

O [Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/)
(ODCS, projeto Bitol da Linux Foundation) é um formato YAML aberto para contratos de
dados, legível por catálogos e ferramentas de governança. Cada arquivo em
`contracts/odcs/` contém:

| Seção | Conteúdo |
|---|---|
| `description` | propósito, uso esperado e limitações |
| `team`, `support` | responsáveis e canal de suporte |
| `schema[].properties` | colunas com tipo lógico, tipo físico, obrigatoriedade, chave |
| `schema[].quality` | regras de qualidade, apontando para os testes dbt e suítes GX que as implementam |
| `slaProperties` | frequência, latência, retenção |
| `customProperties` | política de mudança, convenção de sinais |

Contratos disponíveis:

| Arquivo | Modelo |
|---|---|
| `fct_dre_gerencial.odcs.yaml` | `marts.fct_dre_gerencial` |
| `fct_aging_carteira.odcs.yaml` | `marts.fct_aging_carteira` |
| `fct_orcado_vs_realizado.odcs.yaml` | `marts.fct_orcado_vs_realizado_v2` |

## 5. Sincronia ODCS x dbt

Dois contratos para o mesmo objeto só fazem sentido se não divergirem. O script
`scripts/check_odcs_contracts.py` lê o `manifest.json` gerado pelo `dbt parse` e
verifica, para cada contrato ODCS:

1. O modelo existe (pelo `physicalName`, `schema.tabela`).
2. O modelo tem `contract.enforced: true`.
3. O conjunto de colunas é idêntico (nenhuma a mais, nenhuma a menos).
4. O `physicalType` do ODCS é igual ao `data_type` do dbt.
5. `required: true` corresponde a uma constraint `not_null`.
6. `primaryKey: true` corresponde a uma constraint `primary_key`.

```bash
cd dbt_fpa && dbt parse --target audit && cd ..
python scripts/check_odcs_contracts.py
```

O script roda na task `validar_contratos` do Airflow e no CI. Qualquer divergência
interrompe o pipeline **antes** de qualquer escrita.

## 6. Processo de mudança

| Tipo de mudança | Exemplo | Procedimento |
|---|---|---|
| Compatível | nova coluna opcional | adicionar no SQL, no YAML do dbt e no ODCS; incrementar versão menor do ODCS |
| Incompatível | remover ou renomear coluna, mudar tipo ou grão | criar nova versão do modelo dbt, manter a anterior com `deprecation_date` (mínimo 90 dias), nova versão maior do ODCS, aviso no canal de suporte |
| Regra de negócio | mudar o de-para de uma conta | pull request no seed, revisão do FP&A, testes de conciliação validam o efeito |

#!/usr/bin/env python3
"""
Etapa AUDIT do padrao Write-Audit-Publish (WAP) do projeto FP&A.

O que este script faz
---------------------
1. Confere que a ultima execucao do dbt no banco de AUDITORIA terminou sem
   erros nem falhas de teste (tabela _wap.dbt_execucoes, gravada pelo hook
   on-run-end do dbt).
2. Executa as suites do Great Expectations (GX Core 1.x) definidas em
   quality/expectativas/*.yml contra as tabelas do banco de auditoria.
   Cada expectativa tem uma severidade:
       critica -> reprova a auditoria (bloqueia a publicacao)
       alerta  -> registrada no relatorio, mas nao bloqueia
3. Calcula a "impressao digital" (quantidade de linhas + hash agregado) de cada
   tabela dos esquemas publicaveis. A macro dbt `wap_publicar` recalcula essas
   impressoes antes de publicar e recusa a publicacao se algo mudou depois da
   auditoria.
4. Registra o resultado em _wap.auditorias e _wap.auditoria_tabelas no proprio
   banco de auditoria e grava relatorios JSON e Markdown.

Por que Great Expectations ALEM dos testes do dbt?
--------------------------------------------------
Os testes do dbt cobrem integridade e regras deterministicas (unicidade,
conciliacoes contabeis). O GX cobre PLAUSIBILIDADE estatistica: distribuicoes,
faixas esperadas de margens, volumes de linhas, proporcoes. Sao perguntas do
tipo "este numero faz sentido?", que um analista de FP&A faria antes de enviar
o fechamento para a diretoria.

Uso
---
    python quality/run_audit.py                         # usa FPA_WAREHOUSE_DIR
    python quality/run_audit.py --run-id manual_001
    python quality/run_audit.py --banco /caminho/fpa_audit.duckdb

Codigo de saida: 0 = APROVADO, 1 = REPROVADO, 2 = erro de execucao.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import yaml

RAIZ = Path(__file__).resolve().parents[1]
DIR_EXPECTATIVAS = Path(__file__).resolve().parent / "expectativas"
DBT_PROJECT = RAIZ / "dbt_fpa" / "dbt_project.yml"


# ---------------------------------------------------------------------------
# Estruturas de resultado
# ---------------------------------------------------------------------------

@dataclass
class ResultadoExpectativa:
    suite: str
    tabela: str
    tipo: str
    descricao: str
    severidade: str
    sucesso: bool
    detalhe: dict[str, Any] = field(default_factory=dict)


@dataclass
class ResultadoAuditoria:
    run_id: str
    banco: str
    iniciado_em: str
    status: str = "APROVADO"
    motivos_reprovacao: list[str] = field(default_factory=list)
    expectativas: list[ResultadoExpectativa] = field(default_factory=list)
    tabelas: list[dict[str, Any]] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Utilitarios
# ---------------------------------------------------------------------------

def esquemas_publicaveis() -> list[str]:
    """Le a lista de esquemas publicaveis do dbt_project.yml (fonte unica)."""
    with DBT_PROJECT.open(encoding="utf-8") as fh:
        projeto = yaml.safe_load(fh)
    return list(projeto["vars"]["wap_esquemas_publicados"])


def sql_impressao_digital(esquema: str, tabela: str) -> str:
    """MESMA expressao da macro dbt fpa_impressao_digital_sql (wap_publicar.sql)."""
    return (f"select count(*) as linhas, cast(coalesce(bit_xor(hash(t)), 0) as varchar) "
            f"as impressao_digital from {esquema}.{tabela} as t")


def carregar_suites() -> list[dict[str, Any]]:
    suites = []
    for arquivo in sorted(DIR_EXPECTATIVAS.glob("*.yml")):
        with arquivo.open(encoding="utf-8") as fh:
            spec = yaml.safe_load(fh)
        spec["_arquivo"] = arquivo.name
        suites.append(spec)
    return suites


def resumo_resultado(resultado: Any) -> dict[str, Any]:
    """Extrai as partes uteis (e serializaveis) do resultado de uma expectativa."""
    bruto = resultado.result or {}
    chaves = ("observed_value", "element_count", "unexpected_count", "unexpected_percent",
              "partial_unexpected_list", "missing_count")
    detalhe = {}
    for chave in chaves:
        if chave in bruto:
            valor = bruto[chave]
            if isinstance(valor, list):
                valor = [str(v) for v in valor[:10]]
            elif valor is not None and not isinstance(valor, (int, float, str, bool)):
                valor = str(valor)
            detalhe[chave] = valor
    if resultado.exception_info and resultado.exception_info.get("raised_exception"):
        detalhe["excecao"] = str(resultado.exception_info.get("exception_message"))
    return detalhe


# ---------------------------------------------------------------------------
# Etapas da auditoria
# ---------------------------------------------------------------------------

def verificar_execucao_dbt(con: duckdb.DuckDBPyConnection, auditoria: ResultadoAuditoria) -> None:
    """A ultima execucao do dbt no banco de auditoria nao pode ter erros/falhas."""
    try:
        linha = con.execute(
            """
            select invocation_id, comando, executado_em, qtd_erro, qtd_falha
            from _wap.dbt_execucoes
            order by executado_em desc
            limit 1
            """
        ).fetchone()
    except duckdb.CatalogException:
        auditoria.motivos_reprovacao.append("Nenhuma execucao do dbt registrada em _wap.dbt_execucoes.")
        return
    if linha is None:
        auditoria.motivos_reprovacao.append("Nenhuma execucao do dbt registrada.")
        return
    invocation_id, comando, executado_em, erros, falhas = linha
    print(f"[audit] ultima execucao dbt: {comando} {invocation_id} em {executado_em} "
          f"(erros={erros}, falhas={falhas})")
    if erros or falhas:
        auditoria.motivos_reprovacao.append(
            f"Ultima execucao do dbt ({comando} {invocation_id}) teve {erros} erro(s) e {falhas} falha(s).")


def executar_great_expectations(con: duckdb.DuckDBPyConnection, auditoria: ResultadoAuditoria) -> None:
    """Executa todas as suites de expectativas com GX Core em contexto efemero."""
    import great_expectations as gx
    import great_expectations.expectations as gxe
    from great_expectations.data_context.types.base import ProgressBarsConfig

    contexto = gx.get_context(mode="ephemeral")
    # Logs limpos no Airflow: sem barras de progresso.
    contexto.variables.progress_bars = ProgressBarsConfig(globally=False)
    fonte = contexto.data_sources.add_pandas(name="fpa_audit")

    for spec in carregar_suites():
        nome = spec["suite"]
        tabela = spec["tabela"]
        consulta = spec.get("consulta") or f"select * from {tabela}"
        df = con.execute(consulta).df()
        print(f"[audit] suite {nome}: {tabela} ({len(df)} linhas)")

        ativo = fonte.add_dataframe_asset(name=nome)
        definicao_lote = ativo.add_batch_definition_whole_dataframe(name=f"{nome}_completo")
        suite = contexto.suites.add(gx.ExpectationSuite(name=f"{nome}_suite"))

        for exp in spec["expectativas"]:
            classe = getattr(gxe, exp["tipo"])
            meta = {"severidade": exp.get("severidade", "critica"), "descricao": exp.get("descricao", "")}
            suite.add_expectation(classe(**(exp.get("parametros") or {}), meta=meta))

        validacao = contexto.validation_definitions.add(
            gx.ValidationDefinition(name=f"{nome}_validacao", data=definicao_lote, suite=suite))
        checkpoint = contexto.checkpoints.add(
            gx.Checkpoint(name=f"{nome}_checkpoint", validation_definitions=[validacao],
                          result_format={"result_format": "SUMMARY"}))
        resultado_checkpoint = checkpoint.run(batch_parameters={"dataframe": df})

        for resultado_validacao in resultado_checkpoint.run_results.values():
            for r in resultado_validacao.results:
                cfg = r.expectation_config
                meta = cfg.meta or {}
                item = ResultadoExpectativa(
                    suite=nome,
                    tabela=tabela,
                    tipo=cfg.type,
                    descricao=meta.get("descricao", ""),
                    severidade=meta.get("severidade", "critica"),
                    sucesso=bool(r.success),
                    detalhe=resumo_resultado(r),
                )
                auditoria.expectativas.append(item)
                marcador = "ok   " if item.sucesso else ("FALHA" if item.severidade == "critica" else "ALERTA")
                print(f"         [{marcador}] {item.tipo}: {item.descricao}")
                if not item.sucesso and item.severidade == "critica":
                    auditoria.motivos_reprovacao.append(f"{nome}: {item.tipo} - {item.descricao}")


def calcular_impressoes_digitais(con: duckdb.DuckDBPyConnection, auditoria: ResultadoAuditoria) -> None:
    esquemas = esquemas_publicaveis()
    lista = ", ".join(f"'{e}'" for e in esquemas)
    tabelas = con.execute(
        f"""
        select schema_name, table_name
        from duckdb_tables()
        where database_name = current_database() and schema_name in ({lista})
        order by schema_name, table_name
        """
    ).fetchall()
    for esquema, tabela in tabelas:
        linhas, impressao = con.execute(sql_impressao_digital(esquema, tabela)).fetchone()
        auditoria.tabelas.append({"esquema": esquema, "tabela": tabela, "linhas": int(linhas),
                                  "impressao_digital": str(impressao)})
    print(f"[audit] impressoes digitais calculadas para {len(tabelas)} tabelas em {esquemas}")


def registrar_no_banco(caminho_banco: str, auditoria: ResultadoAuditoria) -> None:
    with duckdb.connect(caminho_banco) as con:
        con.execute("create schema if not exists _wap")
        con.execute(
            """
            create table if not exists _wap.auditorias (
                run_id varchar, auditado_em timestamp, status varchar,
                qtd_expectativas integer, qtd_falhas_criticas integer, qtd_alertas integer,
                motivos varchar
            )
            """
        )
        con.execute(
            """
            create table if not exists _wap.auditoria_tabelas (
                run_id varchar, esquema varchar, tabela varchar, linhas bigint, impressao_digital varchar
            )
            """
        )
        criticas = sum(1 for e in auditoria.expectativas if not e.sucesso and e.severidade == "critica")
        alertas = sum(1 for e in auditoria.expectativas if not e.sucesso and e.severidade != "critica")
        con.execute("delete from _wap.auditorias where run_id = ?", [auditoria.run_id])
        con.execute("delete from _wap.auditoria_tabelas where run_id = ?", [auditoria.run_id])
        con.execute(
            "insert into _wap.auditorias values (?, current_timestamp, ?, ?, ?, ?, ?)",
            [auditoria.run_id, auditoria.status, len(auditoria.expectativas), criticas, alertas,
             " | ".join(auditoria.motivos_reprovacao)],
        )
        if auditoria.status == "APROVADO":
            con.executemany(
                "insert into _wap.auditoria_tabelas values (?, ?, ?, ?, ?)",
                [(auditoria.run_id, t["esquema"], t["tabela"], t["linhas"], t["impressao_digital"])
                 for t in auditoria.tabelas],
            )


def gravar_relatorios(diretorio: Path, auditoria: ResultadoAuditoria) -> Path:
    diretorio.mkdir(parents=True, exist_ok=True)
    nome_seguro = "".join(c if c.isalnum() or c in "-_" else "_" for c in auditoria.run_id)
    caminho_json = diretorio / f"auditoria_{nome_seguro}.json"
    caminho_md = diretorio / f"auditoria_{nome_seguro}.md"

    dados = {
        "run_id": auditoria.run_id,
        "banco": auditoria.banco,
        "iniciado_em": auditoria.iniciado_em,
        "status": auditoria.status,
        "motivos_reprovacao": auditoria.motivos_reprovacao,
        "expectativas": [e.__dict__ for e in auditoria.expectativas],
        "tabelas": auditoria.tabelas,
    }
    caminho_json.write_text(json.dumps(dados, indent=2, ensure_ascii=False, default=str), encoding="utf-8")

    linhas = [
        f"# Relatorio de auditoria - {auditoria.run_id}",
        "",
        f"- Status: **{auditoria.status}**",
        f"- Banco auditado: `{auditoria.banco}`",
        f"- Inicio: {auditoria.iniciado_em}",
        f"- Expectativas avaliadas: {len(auditoria.expectativas)}",
        f"- Tabelas com impressao digital: {len(auditoria.tabelas)}",
        "",
    ]
    if auditoria.motivos_reprovacao:
        linhas += ["## Motivos de reprovacao", ""] + [f"- {m}" for m in auditoria.motivos_reprovacao] + [""]
    linhas += ["## Expectativas", "", "| Suite | Expectativa | Severidade | Resultado | Valor observado |",
               "|---|---|---|---|---|"]
    for e in auditoria.expectativas:
        resultado = "ok" if e.sucesso else ("FALHA" if e.severidade == "critica" else "ALERTA")
        observado = e.detalhe.get("observed_value", e.detalhe.get("unexpected_percent", ""))
        linhas.append(f"| {e.suite} | {e.descricao or e.tipo} | {e.severidade} | {resultado} | {observado} |")
    linhas += ["", "## Tabelas auditadas", "", "| Esquema | Tabela | Linhas |", "|---|---|---|"]
    for t in auditoria.tabelas:
        linhas.append(f"| {t['esquema']} | {t['tabela']} | {t['linhas']} |")
    caminho_md.write_text("\n".join(linhas) + "\n", encoding="utf-8")
    return caminho_md


# ---------------------------------------------------------------------------
# Programa principal
# ---------------------------------------------------------------------------

def main() -> int:
    diretorio_warehouse = Path(os.environ.get("FPA_WAREHOUSE_DIR", RAIZ / "warehouse"))
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--banco", default=str(diretorio_warehouse / "fpa_audit.duckdb"),
                        help="Arquivo DuckDB de auditoria")
    parser.add_argument("--run-id", default=None, help="Identificador da execucao (padrao: gerado)")
    parser.add_argument("--relatorios", default=str(diretorio_warehouse / "relatorios_auditoria"),
                        help="Diretorio dos relatorios JSON/Markdown")
    args = parser.parse_args()

    run_id = args.run_id or f"manual__{datetime.now():%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"
    auditoria = ResultadoAuditoria(run_id=run_id, banco=args.banco,
                                   iniciado_em=datetime.now().isoformat(timespec="seconds"))
    print(f"[audit] run_id={run_id} banco={args.banco}")

    if not Path(args.banco).exists():
        print(f"[audit] ERRO: banco de auditoria nao encontrado: {args.banco}", file=sys.stderr)
        return 2

    # Leitura em modo somente leitura: a auditoria nao pode alterar o que audita.
    with duckdb.connect(args.banco, read_only=True) as con:
        verificar_execucao_dbt(con, auditoria)
        executar_great_expectations(con, auditoria)
        calcular_impressoes_digitais(con, auditoria)

    auditoria.status = "REPROVADO" if auditoria.motivos_reprovacao else "APROVADO"
    registrar_no_banco(args.banco, auditoria)
    relatorio = gravar_relatorios(Path(args.relatorios), auditoria)

    print(f"[audit] relatorio: {relatorio}")
    print(f"[audit] RESULTADO: {auditoria.status}")
    for motivo in auditoria.motivos_reprovacao:
        print(f"[audit]   - {motivo}")
    return 0 if auditoria.status == "APROVADO" else 1


if __name__ == "__main__":
    sys.exit(main())

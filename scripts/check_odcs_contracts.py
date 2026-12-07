#!/usr/bin/env python3
"""
Verifica a sincronia entre os data contracts ODCS (contracts/odcs/*.yaml) e os
contratos tecnicos do dbt (manifest.json).

Para cada contrato ODCS e cada objeto em `schema`:
  1. Localiza o modelo dbt correspondente pelo physicalName (esquema.tabela).
  2. Exige que o modelo tenha `contract.enforced: true`.
  3. Compara o conjunto de colunas (nenhuma a mais, nenhuma a menos).
  4. Compara o tipo fisico (physicalType x data_type), normalizando caixa e espacos.
  5. Compara obrigatoriedade: required: true exige constraint not_null no dbt.
  6. Compara chave primaria: primaryKey: true exige constraint primary_key no dbt.

Pre-requisito: `dbt parse` (ou qualquer comando que gere target/manifest.json).

Uso:
    python scripts/check_odcs_contracts.py
    python scripts/check_odcs_contracts.py --manifest dbt_fpa/target/manifest.json

Codigo de saida: 0 = contratos sincronizados; 1 = divergencias encontradas.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import yaml

RAIZ = Path(__file__).resolve().parents[1]


def normalizar_tipo(tipo: str | None) -> str:
    return (tipo or "").replace(" ", "").lower()


def indexar_modelos(manifest: dict) -> dict[str, dict]:
    """Indexa os modelos do manifest por 'esquema.nome_da_relacao'."""
    indice = {}
    for no in manifest["nodes"].values():
        if no["resource_type"] != "model":
            continue
        relacao = no.get("alias") or no["name"]
        indice[f"{no['schema']}.{relacao}"] = no
    return indice


def verificar_contrato(caminho: Path, modelos: dict[str, dict]) -> list[str]:
    erros: list[str] = []
    contrato = yaml.safe_load(caminho.read_text(encoding="utf-8"))
    for objeto in contrato.get("schema", []):
        nome_fisico = objeto["physicalName"]
        modelo = modelos.get(nome_fisico)
        prefixo = f"{caminho.name} -> {nome_fisico}"
        if modelo is None:
            erros.append(f"{prefixo}: modelo dbt nao encontrado no manifest")
            continue
        if not modelo["config"].get("contract", {}).get("enforced"):
            erros.append(f"{prefixo}: modelo dbt sem contract.enforced = true")

        colunas_dbt = modelo["columns"]
        propriedades = {p["name"]: p for p in objeto.get("properties", [])}

        faltando_no_dbt = sorted(set(propriedades) - set(colunas_dbt))
        sobrando_no_dbt = sorted(set(colunas_dbt) - set(propriedades))
        if faltando_no_dbt:
            erros.append(f"{prefixo}: colunas do contrato ausentes no dbt: {faltando_no_dbt}")
        if sobrando_no_dbt:
            erros.append(f"{prefixo}: colunas do dbt ausentes no contrato: {sobrando_no_dbt}")

        for nome, prop in propriedades.items():
            coluna = colunas_dbt.get(nome)
            if coluna is None:
                continue
            tipo_contrato = normalizar_tipo(prop.get("physicalType"))
            tipo_dbt = normalizar_tipo(coluna.get("data_type"))
            if tipo_contrato != tipo_dbt:
                erros.append(f"{prefixo}.{nome}: tipo divergente (ODCS={tipo_contrato}, dbt={tipo_dbt})")

            restricoes = {r["type"] for r in coluna.get("constraints", [])}
            if prop.get("required") and "not_null" not in restricoes:
                erros.append(f"{prefixo}.{nome}: required no ODCS, mas sem constraint not_null no dbt")
            if prop.get("primaryKey") and "primary_key" not in restricoes:
                erros.append(f"{prefixo}.{nome}: primaryKey no ODCS, mas sem constraint primary_key no dbt")
    return erros


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--manifest", default=str(RAIZ / "dbt_fpa" / "target" / "manifest.json"))
    parser.add_argument("--contratos", default=str(RAIZ / "contracts" / "odcs"))
    args = parser.parse_args()

    manifest_path = Path(args.manifest)
    if not manifest_path.exists():
        print(f"[odcs] manifest nao encontrado: {manifest_path}. Rode `dbt parse` antes.", file=sys.stderr)
        return 1
    modelos = indexar_modelos(json.loads(manifest_path.read_text(encoding="utf-8")))

    arquivos = sorted(Path(args.contratos).glob("*.odcs.yaml"))
    todos_erros: list[str] = []
    for arquivo in arquivos:
        erros = verificar_contrato(arquivo, modelos)
        situacao = "ok" if not erros else f"{len(erros)} divergencia(s)"
        print(f"[odcs] {arquivo.name}: {situacao}")
        todos_erros.extend(erros)

    for erro in todos_erros:
        print(f"[odcs]   - {erro}")
    print(f"[odcs] {len(arquivos)} contrato(s) verificado(s); {len(todos_erros)} divergencia(s).")
    return 1 if todos_erros else 0


if __name__ == "__main__":
    sys.exit(main())

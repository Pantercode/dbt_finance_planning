#!/usr/bin/env python3
"""
Gerador de dados sinteticos para o projeto FP&A (dbt + DuckDB), com cenarios de
negocio opcionalmente criados pelo Google Gemini.

Objetivo
--------
Produzir um conjunto de arquivos Parquet que imita as extracoes de quatro
sistemas de origem de uma distribuidora ficticia:

    erp/          Razao contabil (lancamentos em partidas dobradas), plano de contas
                  e centros de custo. Os lancamentos sao particionados por mes de
                  carga (Hive partitioning: ano_mes=AAAA-MM), como faria um data lake.
    cobranca/     Cadastro de clientes, faturas (contas a receber) e recebimentos.
    planejamento/ Versoes de orcamento anual e de forecasts (rolling forecast) e os
                  valores planejados por mes, conta e centro de custo.
    mercado/      Cotacoes diarias de cambio (USD/BRL), no estilo PTAX.

Duas camadas: CENARIO e MOTOR
-----------------------------
1. CENARIO (o "o que acontece com o negocio"): crescimento, sazonalidade,
   choques de vendas e de custo, piora de credito, perfil de pagamento por rating,
   metas do orcamento e a carteira de clientes (nomes ficticios, segmento, UF e
   rating). Pode vir de tres lugares:
       * cenario padrao embutido neste arquivo (deterministico, usado no CI);
       * Google Gemini (--gemini), que inventa um cenario novo e coerente;
       * um arquivo JSON salvo anteriormente (--cenario), para reproduzir uma
         execucao.
   Todo cenario passa por validacao: valores fora das faixas permitidas sao
   ajustados aos limites e campos ausentes recebem o valor padrao.

2. MOTOR (o "como isso vira dado contabil"): deterministico, controlado pela
   semente. Gera faturas, recebimentos e lancamentos em partidas dobradas a partir
   do cenario. O Gemini NUNCA gera lancamentos diretamente: assim as conciliacoes
   que o projeto testa continuam fechando:

   * Toda fatura emitida gera D Contas a Receber / C Receita Bruta.
   * Todo recebimento gera D Caixa / C Contas a Receber.
   * Toda baixa por perda gera D Perdas com Creditos / C Contas a Receber.
     Assim, o saldo contabil da conta 1.1.02 em qualquer data-base e igual ao saldo
     em aberto da carteira (aging). Um teste dbt verifica isso.
   * Os meses ja realizados dentro de cada forecast sao iguais ao realizado contabil
     (convertido pela mesma regra de cambio usada no dbt). Outro teste verifica isso.
   * O orcamento de cada ano e derivado do realizado do ano anterior com as metas
     do cenario, o que gera desvios plausiveis no orcado x realizado.

Sujeira proposital (para a camada staging tratar)
-------------------------------------------------
* ~1% das faturas aparecem duplicadas (reextracao), com _extraido_em diferente.
* UF de alguns clientes em minusculas e razao social com espacos extras.
* Clientes sem rating de credito (NR no cenario vira nulo na origem).
* Lancamentos CANCELADOS (rascunhos descartados) que nao podem entrar no DRE.
* Estornos (lancamento errado + lancamento de estorno), que se anulam.
* O sistema de planejamento exporta a conta contabil sem pontos ("3101").
* Uma versao de forecast em RASCUNHO que nao pode ser usada nos marts.

Uso
---
    python scripts/generate_data.py                          # cenario padrao
    python scripts/generate_data.py --gemini                 # cenario novo via Gemini
    python scripts/generate_data.py --gemini \\
        --instrucao "crise de credito no varejo a partir de 2025-09"
    python scripts/generate_data.py --cenario data/raw/_cenario.json   # reproduz
    python scripts/generate_data.py --saida /tmp/raw --data-corte 2026-06-30 --semente 7

O cenario efetivamente usado e sempre gravado em <saida>/_cenario.json.

Variaveis de ambiente (apenas para --gemini):
    GEMINI_API_KEY   chave da API do Google Gemini (obrigatoria)
    GEMINI_MODEL     modelo (padrao: gemini-flash-latest)

Dependencias: biblioteca padrao e o pacote `duckdb`. A chamada ao Gemini usa a
API REST via urllib, sem SDK adicional.
"""

from __future__ import annotations

import argparse
import copy
import csv
import json
import math
import os
import random
import re
import shutil
import tempfile
import time as relogio
import unicodedata
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import duckdb

# ---------------------------------------------------------------------------
# Parametros fixos da estrutura (nao mudam com o cenario)
# ---------------------------------------------------------------------------

SEMENTE_PADRAO = 42
DATA_INICIO = date(2024, 1, 1)
DATA_CORTE_PADRAO = date(2026, 11, 30)
QTD_CLIENTES_PROCEDURAIS = 420

# Pecas para montar razoes sociais proximas da realidade quando o Gemini nao e
# usado. Seguem os padroes mais comuns do cadastro brasileiro: ramo de atividade
# + sobrenome de familia ("Comercial Oliveira & Filhos Ltda"), ramo + nome de
# santo, lugar ou elemento da natureza ("Distribuidora Santa Rita Ltda") e
# industrias com "S.A.". As combinacoes sao ficticias; nenhuma e copiada de uma
# empresa existente.
SOBRENOMES = [
    "Silva", "Oliveira", "Souza", "Pereira", "Almeida", "Costa", "Ferreira", "Rodrigues", "Gomes",
    "Martins", "Araujo", "Ribeiro", "Carvalho", "Rocha", "Barbosa", "Teixeira", "Moreira", "Cardoso",
    "Mendes", "Nunes", "Correia", "Lopes", "Vieira", "Monteiro", "Moura", "Cavalcanti", "Batista",
    "Freitas", "Dias", "Castro", "Campos", "Fonseca", "Machado", "Andrade", "Tavares", "Pacheco",
    "Siqueira", "Bittencourt", "Schmidt", "Muller", "Zanella", "Bortolini", "Tomazini", "Nakamura",
    "Yamada", "Haddad", "Salomao", "Brandao", "Queiroz", "Sampaio", "Figueiredo", "Rezende",
]
NUCLEOS_NOME = [
    "Sao Jorge", "Santa Rita", "Bom Jesus", "Sao Cristovao", "Santa Luzia", "Nossa Senhora Aparecida",
    "Nova Esperanca", "Vale Verde", "Serra Azul", "Rio Claro", "Tres Irmaos", "Ipe Amarelo",
    "Jequitiba", "Aroeira", "Primavera", "Novo Horizonte", "Planalto", "Cerrado", "Pantanal",
    "Litoral Norte", "Mantiqueira", "Paranapanema", "Vale do Sapucai", "Alto Uruguai", "Agreste",
    "Sertao", "Boa Vista", "Bela Vista", "Estrela do Sul", "Cruzeiro", "Pioneira", "Progresso",
    "Uniao", "Alianca", "Real", "Imperial", "Continental", "Triangulo", "Capixaba", "Gaucha",
    "Mineira", "Paulista", "Fluminense", "Baiana", "Potiguar", "Catarinense", "Goiana",
]
RAMOS_POR_SEGMENTO = {
    "VAREJO": [
        "Comercial", "Casa de Materiais", "Materiais de Construcao", "Deposito", "Home Center",
        "Ferragens", "Mercantil", "Loja de Tintas", "Eletrica e Hidraulica", "Madeireira",
    ],
    "ATACADO": [
        "Distribuidora", "Atacadista", "Comercio Atacadista", "Distribuicao e Logistica",
        "Representacoes", "Importadora e Distribuidora", "Central de Abastecimento",
    ],
    "INDUSTRIA": [
        "Metalurgica", "Industria de Plasticos", "Ceramica", "Tecelagem", "Industria Moveleira",
        "Alimentos", "Embalagens", "Quimica", "Fundicao", "Construtora", "Agroindustrial",
    ],
    "SETOR_PUBLICO": [
        "Consorcio Intermunicipal de Saude", "Servico Autonomo de Agua e Esgoto",
        "Fundacao Municipal de Educacao", "Companhia de Habitacao", "Autarquia de Obras",
        "Consorcio Publico de Infraestrutura",
    ],
}
SUFIXOS_POR_SEGMENTO = {
    "VAREJO": [("Ltda", 70), ("ME", 20), ("EPP", 10)],
    "ATACADO": [("Ltda", 80), ("S.A.", 15), ("EPP", 5)],
    "INDUSTRIA": [("S.A.", 45), ("Ltda", 55)],
    "SETOR_PUBLICO": [("", 100)],
}

UNIDADES_NEGOCIO = {
    "UN-DIST": "Distribuicao",
    "UN-SERV": "Servicos",
    "UN-CORP": "Corporativo",
}

# (centro_custo_id, nome, unidade_negocio_id, responsavel)
CENTROS_CUSTO = [
    ("CC-100", "Comercial Sudeste", "UN-DIST", "Gerencia Comercial Sudeste"),
    ("CC-110", "Comercial Sul e Nordeste", "UN-DIST", "Gerencia Comercial Regional"),
    ("CC-120", "Logistica", "UN-DIST", "Gerencia de Logistica"),
    ("CC-200", "Servicos Tecnicos", "UN-SERV", "Gerencia de Servicos"),
    ("CC-300", "Administrativo", "UN-CORP", "Diretoria Administrativa"),
    ("CC-310", "Tecnologia", "UN-CORP", "Gerencia de Tecnologia"),
    ("CC-320", "Financeiro", "UN-CORP", "Diretoria Financeira"),
    ("CC-400", "Marketing", "UN-DIST", "Gerencia de Marketing"),
]

# (conta_id, descricao, natureza, grupo_contabil, conta_sintetica)
# natureza: D = devedora (aumenta a debito), C = credora (aumenta a credito)
PLANO_CONTAS = [
    ("1.1.01", "Caixa e Equivalentes de Caixa", "D", "ATIVO", "1.1"),
    ("1.1.02", "Contas a Receber de Clientes", "D", "ATIVO", "1.1"),
    ("1.1.03", "Estoques de Mercadorias", "D", "ATIVO", "1.1"),
    ("1.2.02", "Depreciacao Acumulada", "C", "ATIVO", "1.2"),
    ("2.1.01", "Fornecedores", "C", "PASSIVO", "2.1"),
    ("2.1.02", "Obrigacoes Fiscais", "C", "PASSIVO", "2.1"),
    ("2.1.03", "Obrigacoes Trabalhistas", "C", "PASSIVO", "2.1"),
    ("2.1.04", "Devolucoes a Pagar a Clientes", "C", "PASSIVO", "2.1"),
    ("3.1.01", "Receita Bruta de Vendas de Mercadorias", "C", "RECEITA", "3.1"),
    ("3.1.02", "Receita Bruta de Prestacao de Servicos", "C", "RECEITA", "3.1"),
    ("3.2.01", "Impostos sobre Vendas", "D", "DEDUCAO", "3.2"),
    ("3.2.02", "Devolucoes e Abatimentos", "D", "DEDUCAO", "3.2"),
    ("4.1.01", "Custo das Mercadorias Vendidas", "D", "CUSTO", "4.1"),
    ("4.1.02", "Custo dos Servicos Prestados", "D", "CUSTO", "4.1"),
    ("5.1.01", "Salarios e Encargos Comerciais", "D", "DESPESA", "5.1"),
    ("5.1.02", "Comissoes sobre Vendas", "D", "DESPESA", "5.1"),
    ("5.1.03", "Marketing e Publicidade", "D", "DESPESA", "5.1"),
    ("5.1.04", "Fretes sobre Vendas", "D", "DESPESA", "5.1"),
    ("5.2.01", "Salarios e Encargos Administrativos", "D", "DESPESA", "5.2"),
    ("5.2.02", "Alugueis e Condominios", "D", "DESPESA", "5.2"),
    ("5.2.03", "Tecnologia e Software", "D", "DESPESA", "5.2"),
    ("5.2.04", "Servicos de Terceiros", "D", "DESPESA", "5.2"),
    ("5.2.05", "Perdas com Creditos de Clientes", "D", "DESPESA", "5.2"),
    ("5.3.01", "Depreciacao e Amortizacao", "D", "DESPESA", "5.3"),
    ("6.1.01", "Receitas Financeiras", "C", "FINANCEIRO", "6.1"),
    ("6.2.01", "Despesas Financeiras", "D", "FINANCEIRO", "6.2"),
    ("7.1.01", "IRPJ e CSLL", "D", "TRIBUTO", "7.1"),
]
NATUREZA = {c[0]: c[2] for c in PLANO_CONTAS}
CONTAS_RESULTADO = {c[0] for c in PLANO_CONTAS if c[3] not in ("ATIVO", "PASSIVO")}

# Despesas recorrentes: (conta, centro_custo, valor_base_mensal, moeda, contrapartida, comportamento)
#   folha     -> reajuste de 6% em maio (dissidio) e pequeno ruido
#   fixo      -> reajuste de 4,5% em janeiro (contratos indexados) e ruido baixo
#   marketing -> campanhas no quarto trimestre (x1,6)
#   ruido     -> valor oscilante em torno da base
DESPESAS_RECORRENTES = [
    ("5.1.01", "CC-100", 98_000, "BRL", "2.1.03", "folha"),
    ("5.1.01", "CC-110", 72_000, "BRL", "2.1.03", "folha"),
    ("5.1.01", "CC-120", 64_000, "BRL", "2.1.03", "folha"),
    ("5.1.01", "CC-400", 38_000, "BRL", "2.1.03", "folha"),
    ("5.1.03", "CC-400", 42_000, "BRL", "2.1.01", "marketing"),
    ("5.2.01", "CC-300", 125_000, "BRL", "2.1.03", "folha"),
    ("5.2.01", "CC-310", 86_000, "BRL", "2.1.03", "folha"),
    ("5.2.01", "CC-320", 74_000, "BRL", "2.1.03", "folha"),
    ("5.2.01", "CC-200", 52_000, "BRL", "2.1.03", "folha"),
    ("5.2.02", "CC-300", 46_000, "BRL", "2.1.01", "fixo"),
    ("5.2.03", "CC-310", 27_000, "BRL", "2.1.01", "fixo"),
    ("5.2.03", "CC-310", 4_200, "USD", "2.1.01", "fixo"),  # licencas cobradas em dolar
    ("5.2.04", "CC-300", 31_000, "BRL", "2.1.01", "ruido"),
    ("5.2.04", "CC-310", 18_000, "BRL", "2.1.01", "ruido"),
    ("5.3.01", "CC-300", 19_000, "BRL", "1.2.02", "fixo"),
    ("5.3.01", "CC-120", 9_000, "BRL", "1.2.02", "fixo"),
    ("6.1.01", "CC-320", 11_000, "BRL", "1.1.01", "ruido"),
    ("6.2.01", "CC-320", 26_000, "BRL", "1.1.01", "ruido"),
]

UFS_VALIDAS = ["SP", "RJ", "MG", "ES", "PR", "SC", "RS", "BA", "PE", "CE", "RN", "PB", "AL", "SE",
               "PI", "MA", "GO", "MT", "MS", "DF", "AM", "PA", "TO", "RO", "AC", "AP", "RR"]
UFS_PESOS = [("SP", 38), ("RJ", 12), ("MG", 10), ("PR", 8), ("RS", 7), ("SC", 5),
             ("BA", 7), ("PE", 5), ("CE", 4), ("GO", 4)]
UFS_SUDESTE = {"SP", "RJ", "MG", "ES"}

SEGMENTOS = {
    # segmento: (peso, prazo_padrao_dias, atraso_adicional_dias)
    "VAREJO": (45, 30, 0),
    "ATACADO": (25, 45, 2),
    "INDUSTRIA": (20, 60, 4),
    "SETOR_PUBLICO": (10, 90, 25),
}

RATINGS = ["A", "B", "C", "D", "NR"]
RATINGS_PESOS = [("A", 35), ("B", 33), ("C", 19), ("D", 9), ("NR", 4)]
LIMITE_CREDITO = {"A": 400_000, "B": 220_000, "C": 110_000, "D": 45_000, "NR": 30_000}


# ---------------------------------------------------------------------------
# Cenario de negocio
# ---------------------------------------------------------------------------

CENARIO_PADRAO: dict[str, Any] = {
    "origem": "padrao",
    "empresa": "Aurora Distribuidora S.A. (ficticia)",
    "narrativa": (
        "Crescimento organico de cerca de 1,2% ao mes em 2024 e 2025, com sazonalidade "
        "de varejo. A partir de abril de 2026 as vendas desaceleram 8% e o CMV sobe 3 "
        "pontos percentuais. A partir de marco de 2026 os clientes de rating C, D e sem "
        "rating passam a pagar com mais atraso e a inadimplir mais."
    ),
    "crescimento_mensal": 0.012,
    "sazonalidade": [0.86, 0.85, 1.00, 0.96, 1.00, 0.98, 1.00, 1.02, 1.00, 1.05, 1.16, 1.21],
    "volume_faturas_mes": {"distribuicao": 255, "servicos": 56},
    "ticket_medio": {"distribuicao": 11_500, "servicos": 24_000},
    "choque_vendas": {"mes_inicio": "2026-04", "fator": 0.92},
    "pressao_cmv": {"mes_inicio": "2026-04", "pontos_percentuais": 0.03},
    "piora_credito": {
        "mes_inicio": "2026-03",
        "ratings_afetados": ["C", "D", "NR"],
        "multiplicador_inadimplencia": 1.8,
        "multiplicador_atraso": 1.6,
    },
    "perfis_pagamento": {
        "A": {"prob_inadimplencia": 0.002, "atraso_medio_dias": 1, "desvio_padrao_dias": 4},
        "B": {"prob_inadimplencia": 0.010, "atraso_medio_dias": 6, "desvio_padrao_dias": 8},
        "C": {"prob_inadimplencia": 0.040, "atraso_medio_dias": 18, "desvio_padrao_dias": 15},
        "D": {"prob_inadimplencia": 0.120, "atraso_medio_dias": 40, "desvio_padrao_dias": 30},
        "NR": {"prob_inadimplencia": 0.060, "atraso_medio_dias": 22, "desvio_padrao_dias": 20},
    },
    "metas_orcamento": {"receita": 1.14, "custo": 1.12, "despesa": 1.06},
    # Lista vazia = clientes gerados proceduralmente pelo motor.
    "clientes": [],
}

# Faixas aceitas para cada parametro numerico (minimo, maximo). Valores fora da
# faixa sao ajustados ao limite mais proximo. Elas protegem o motor contra
# cenarios absurdos (por exemplo, 100% de inadimplencia) que quebrariam a
# historia contabil ou produziriam volumes de dados excessivos.
LIMITES = {
    "crescimento_mensal": (-0.03, 0.04),
    "sazonalidade": (0.5, 1.6),
    "volume_faturas_mes.distribuicao": (80, 450),
    "volume_faturas_mes.servicos": (15, 150),
    "ticket_medio.distribuicao": (3_000, 60_000),
    "ticket_medio.servicos": (5_000, 120_000),
    "choque_vendas.fator": (0.6, 1.3),
    "pressao_cmv.pontos_percentuais": (-0.05, 0.10),
    "piora_credito.multiplicador_inadimplencia": (0.5, 3.0),
    "piora_credito.multiplicador_atraso": (0.5, 2.5),
    "perfis_pagamento.prob_inadimplencia": (0.0, 0.30),
    "perfis_pagamento.atraso_medio_dias": (-10, 90),
    "perfis_pagamento.desvio_padrao_dias": (1, 60),
    "metas_orcamento.receita": (0.8, 1.4),
    "metas_orcamento.custo": (0.8, 1.4),
    "metas_orcamento.despesa": (0.8, 1.3),
}


def _limitar(valor: Any, chave: str, padrao: float) -> float:
    minimo, maximo = LIMITES[chave]
    try:
        numero = float(valor)
    except (TypeError, ValueError):
        return padrao
    if math.isnan(numero):
        return padrao
    return min(max(numero, minimo), maximo)


def _mes_valido(texto: Any, padrao: str) -> str:
    try:
        datetime.strptime(str(texto), "%Y-%m")
        return str(texto)
    except ValueError:
        return padrao


# ---------------------------------------------------------------------------
# Identidade dos clientes: razao social sem repeticao e CNPJ valido
# ---------------------------------------------------------------------------
# O LLM escolhe os NOMES; o motor escolhe os CNPJs. Motivo: o digito verificador
# do CNPJ e um calculo de modulo 11 que modelos de linguagem erram com
# frequencia, e um CNPJ inventado pelo modelo poderia coincidir com o de uma
# empresa real. Aqui a raiz (8 digitos) e sorteada pelo rng da execucao, a filial
# e sempre 0001 (matriz) e os dois digitos verificadores sao calculados.

SUFIXOS_SOCIETARIOS = {"LTDA", "SA", "S A", "ME", "EPP", "EIRELI", "MEI", "SS", "SLU", "CIA"}

PESOS_CNPJ_DV1 = [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]
PESOS_CNPJ_DV2 = [6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]


def chave_nome_empresa(nome: str) -> str:
    """Chave de comparacao de razao social: sem acento, caixa, pontuacao e sufixo.

    "Comercial Ipê Ltda." e "COMERCIAL IPE S/A" geram a mesma chave
    ("COMERCIAL IPE"), portanto contam como nome repetido.
    """
    sem_acento = unicodedata.normalize("NFKD", nome).encode("ascii", "ignore").decode("ascii")
    palavras = re.sub(r"[^A-Z0-9]+", " ", sem_acento.upper()).split()
    while palavras and palavras[-1] in SUFIXOS_SOCIETARIOS:
        palavras.pop()
    # "S A" (de "S.A." ou "S/A") vira duas palavras soltas: remove o par.
    while len(palavras) >= 2 and palavras[-2:] == ["S", "A"]:
        palavras = palavras[:-2]
    return " ".join(palavras)


def digitos_verificadores_cnpj(base12: str) -> str:
    """Calcula os 2 digitos verificadores de um CNPJ (modulo 11).

    Usa ord(c) - 48 como valor de cada caractere, regra que vale tanto para o
    CNPJ numerico quanto para o CNPJ alfanumerico da Receita Federal (IN RFB
    2.229/2024, em vigor a partir de julho de 2026): '0'..'9' valem 0..9 e
    'A'..'Z' valem 17..42. O teste generico dbt `cnpj_valido` usa a mesma regra.
    """
    def dv(texto: str, pesos: list[int]) -> str:
        resto = sum((ord(ch) - 48) * peso for ch, peso in zip(texto, pesos)) % 11
        return "0" if resto < 2 else str(11 - resto)

    d1 = dv(base12, PESOS_CNPJ_DV1)
    return d1 + dv(base12 + d1, PESOS_CNPJ_DV2)


def cnpj_valido(cnpj: str) -> bool:
    """True se o CNPJ (com ou sem mascara) tiver 14 posicoes e DVs corretos."""
    limpo = re.sub(r"[^0-9A-Z]", "", cnpj.upper())
    if len(limpo) != 14 or not limpo[12:].isdigit() or len(set(limpo)) == 1:
        return False
    return digitos_verificadores_cnpj(limpo[:12]) == limpo[12:]


def formatar_cnpj(cnpj14: str) -> str:
    """00000000000191 -> 00.000.000/0001-91"""
    return f"{cnpj14[:2]}.{cnpj14[2:5]}.{cnpj14[5:8]}/{cnpj14[8:12]}-{cnpj14[12:]}"


def gerar_cnpj(rng: random.Random, usados: set[str]) -> str:
    """Sorteia um CNPJ de matriz (filial 0001) valido e ainda nao usado.

    A unicidade e garantida pela raiz de 8 digitos: duas empresas diferentes
    nunca compartilham a raiz, entao o conjunto `usados` guarda as raizes.
    Retorna os 14 digitos sem mascara.
    """
    while True:
        raiz = f"{rng.randint(1_000_000, 99_999_999):08d}"
        if raiz in usados or len(set(raiz)) == 1:
            continue
        usados.add(raiz)
        base12 = raiz + "0001"
        return base12 + digitos_verificadores_cnpj(base12)


def validar_cenario(bruto: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """Normaliza um cenario: completa campos ausentes e ajusta valores aos limites.

    Retorna o cenario validado e a lista de ajustes feitos (para auditoria).
    """
    p = CENARIO_PADRAO
    c = copy.deepcopy(p)
    ajustes: list[str] = []

    def ajustar(chave: str, original: Any, final: Any) -> None:
        if original is None:
            ajustes.append(f"{chave}: ausente, usado padrao {final}")
        elif isinstance(original, (int, float)) and abs(float(original) - float(final)) > 1e-12:
            ajustes.append(f"{chave}: {original} ajustado para {final}")

    for texto in ("origem", "empresa", "narrativa"):
        if isinstance(bruto.get(texto), str) and bruto[texto].strip():
            c[texto] = bruto[texto].strip()

    c["crescimento_mensal"] = _limitar(bruto.get("crescimento_mensal"), "crescimento_mensal",
                                       p["crescimento_mensal"])
    ajustar("crescimento_mensal", bruto.get("crescimento_mensal"), c["crescimento_mensal"])

    sazonalidade = bruto.get("sazonalidade")
    if isinstance(sazonalidade, list) and len(sazonalidade) == 12:
        c["sazonalidade"] = [_limitar(v, "sazonalidade", 1.0) for v in sazonalidade]
    else:
        ajustes.append("sazonalidade: invalida, usado padrao")

    for grupo, campos in (("volume_faturas_mes", ("distribuicao", "servicos")),
                          ("ticket_medio", ("distribuicao", "servicos")),
                          ("metas_orcamento", ("receita", "custo", "despesa"))):
        origem = bruto.get(grupo) or {}
        for campo in campos:
            chave = f"{grupo}.{campo}"
            c[grupo][campo] = _limitar(origem.get(campo), chave, p[grupo][campo])
            ajustar(chave, origem.get(campo), c[grupo][campo])
    c["volume_faturas_mes"] = {k: int(round(v)) for k, v in c["volume_faturas_mes"].items()}

    choque = bruto.get("choque_vendas") or {}
    c["choque_vendas"] = {
        "mes_inicio": _mes_valido(choque.get("mes_inicio"), p["choque_vendas"]["mes_inicio"]),
        "fator": _limitar(choque.get("fator"), "choque_vendas.fator", p["choque_vendas"]["fator"]),
    }
    cmv = bruto.get("pressao_cmv") or {}
    c["pressao_cmv"] = {
        "mes_inicio": _mes_valido(cmv.get("mes_inicio"), p["pressao_cmv"]["mes_inicio"]),
        "pontos_percentuais": _limitar(cmv.get("pontos_percentuais"), "pressao_cmv.pontos_percentuais",
                                       p["pressao_cmv"]["pontos_percentuais"]),
    }
    piora = bruto.get("piora_credito") or {}
    afetados = [r for r in (piora.get("ratings_afetados") or []) if r in RATINGS]
    c["piora_credito"] = {
        "mes_inicio": _mes_valido(piora.get("mes_inicio"), p["piora_credito"]["mes_inicio"]),
        "ratings_afetados": afetados or p["piora_credito"]["ratings_afetados"],
        "multiplicador_inadimplencia": _limitar(piora.get("multiplicador_inadimplencia"),
                                                "piora_credito.multiplicador_inadimplencia",
                                                p["piora_credito"]["multiplicador_inadimplencia"]),
        "multiplicador_atraso": _limitar(piora.get("multiplicador_atraso"),
                                         "piora_credito.multiplicador_atraso",
                                         p["piora_credito"]["multiplicador_atraso"]),
    }

    perfis = bruto.get("perfis_pagamento") or {}
    for rating in RATINGS:
        origem = perfis.get(rating) or {}
        for campo in ("prob_inadimplencia", "atraso_medio_dias", "desvio_padrao_dias"):
            chave = f"perfis_pagamento.{campo}"
            c["perfis_pagamento"][rating][campo] = _limitar(origem.get(campo), chave,
                                                            p["perfis_pagamento"][rating][campo])

    # Clientes: campos validados e razao social UNICA. A comparacao usa a chave
    # normalizada (sem acentos, sem pontuacao, sem caixa e sem espacos extras),
    # entao "Comercial Ipe Ltda" e "COMERCIAL IPÊ LTDA." contam como repetidos.
    clientes = []
    nomes_vistos: set[str] = set()
    for item in bruto.get("clientes") or []:
        if not isinstance(item, dict):
            continue
        nome = " ".join(str(item.get("razao_social", "")).split())[:120]
        segmento = str(item.get("segmento", "")).upper()
        uf = str(item.get("uf", "")).upper()
        rating = str(item.get("rating_credito", "")).upper()
        if not nome or segmento not in SEGMENTOS or uf not in UFS_VALIDAS or rating not in RATINGS:
            ajustes.append(f"cliente descartado por campos invalidos: {item}")
            continue
        # Genericos: "Cliente 01", "Empresa X", "Company ABC" ou qualquer numeracao.
        # "Empresa Municipal de Obras ..." e nome real de orgao e continua valido.
        if (re.match(r"(?i)^(cliente|company|customer)\b", nome)
                or re.match(r"(?i)^empresa\s+\S{1,3}(\s+(ltda|s\.?a\.?|me|epp))?$", nome)
                or re.search(r"\d", nome)):
            ajustes.append(f"cliente descartado por nome generico, fora da realidade: {nome}")
            continue
        chave = chave_nome_empresa(nome)
        if chave in nomes_vistos:
            ajustes.append(f"cliente descartado por razao social repetida: {nome}")
            continue
        nomes_vistos.add(chave)
        clientes.append({"razao_social": nome, "segmento": segmento, "uf": uf, "rating_credito": rating})
    if bruto.get("clientes") and len(clientes) < 30:
        ajustes.append(f"apenas {len(clientes)} clientes validos (minimo 30): usando clientes procedurais")
        clientes = []
    c["clientes"] = clientes
    return c, ajustes


# ---------------------------------------------------------------------------
# Integracao com o Google Gemini
# ---------------------------------------------------------------------------

def _numero(descricao: str) -> dict:
    return {"type": "NUMBER", "description": descricao}


_PERFIL_SCHEMA = {
    "type": "OBJECT",
    "description": (
        "Comportamento de pagamento dos clientes deste rating. Alimenta as colunas "
        "cobranca/recebimentos.data_recebimento, valor_recebido e tipo_recebimento "
        "(PAGAMENTO ou BAIXA_PERDA) e, por consequencia, o aging e a PDD."
    ),
    "properties": {
        "prob_inadimplencia": _numero(
            "Probabilidade (fracao entre 0 e 0.3) de uma fatura deste rating NUNCA ser paga "
            "integralmente. O saldo nao pago vira BAIXA_PERDA 365 dias apos o vencimento "
            "(conta contabil 5.2.05 Perdas com Creditos). Ex.: 0.04 = 4% das faturas."),
        "atraso_medio_dias": _numero(
            "Atraso medio, em dias corridos apos data_vencimento, das faturas pagas. "
            "Negativo = paga antes do vencimento. Faixa -10 a 90. Define dias_atraso no aging."),
        "desvio_padrao_dias": _numero(
            "Desvio padrao (dias) do atraso em torno da media. Faixa 1 a 60. Valores maiores "
            "espalham os titulos por mais faixas de aging."),
    },
    "required": ["prob_inadimplencia", "atraso_medio_dias", "desvio_padrao_dias"],
}

SCHEMA_CENARIO_GEMINI = {
    "type": "OBJECT",
    "description": "Cenario de negocio de uma distribuidora brasileira ficticia, usado por um motor deterministico.",
    "properties": {
        "empresa": {
            "type": "STRING",
            "description": "Razao social ficticia da empresa analisada (nao usar empresa real). Apenas documental.",
        },
        "narrativa": {
            "type": "STRING",
            "description": (
                "3 a 6 frases em portugues explicando a historia do cenario (crescimento, choques, "
                "credito). Deve ser coerente com os numeros dos demais campos."),
        },
        "crescimento_mensal": _numero(
            "Crescimento organico composto do volume de faturas por mes (fracao). Faixa -0.03 a 0.04. "
            "Ex.: 0.012 = +1,2% ao mes. Afeta a quantidade de linhas em cobranca/faturas e a "
            "receita bruta (contas 3.1.01 e 3.1.02) de toda a DRE."),
        "sazonalidade": {
            "type": "ARRAY",
            "description": (
                "Exatamente 12 indices multiplicativos do volume de faturas, de janeiro (posicao 1) "
                "a dezembro (posicao 12). Cada valor entre 0.5 e 1.6; a media deve ficar perto de 1.0. "
                "Ex.: varejo tem janeiro/fevereiro fracos (0.85) e novembro/dezembro fortes (1.2)."),
            "items": {"type": "NUMBER"},
            "minItems": 12,
            "maxItems": 12,
        },
        "volume_faturas_mes": {
            "type": "OBJECT",
            "description": "Quantidade base de faturas emitidas por mes no inicio do periodo (antes de crescimento e sazonalidade).",
            "properties": {
                "distribuicao": {
                    "type": "INTEGER",
                    "description": (
                        "Faturas/mes da unidade UN-DIST (venda de mercadorias, conta 3.1.01, centros "
                        "de custo CC-100 Sudeste e CC-110 demais regioes). Faixa 80 a 450."),
                },
                "servicos": {
                    "type": "INTEGER",
                    "description": (
                        "Faturas/mes da unidade UN-SERV (servicos tecnicos, conta 3.1.02, centro de "
                        "custo CC-200). Faixa 15 a 150."),
                },
            },
            "required": ["distribuicao", "servicos"],
        },
        "ticket_medio": {
            "type": "OBJECT",
            "description": "Valor medio, em reais (BRL), de cada fatura. Alimenta cobranca/faturas.valor_bruto.",
            "properties": {
                "distribuicao": _numero("Ticket medio em BRL das faturas de mercadorias (UN-DIST). Faixa 3000 a 60000."),
                "servicos": _numero("Ticket medio em BRL das faturas de servicos (UN-SERV). Faixa 5000 a 120000."),
            },
            "required": ["distribuicao", "servicos"],
        },
        "choque_vendas": {
            "type": "OBJECT",
            "description": "Mudanca estrutural no volume de vendas a partir de um mes (recessao, perda de cliente, novo contrato).",
            "properties": {
                "mes_inicio": {
                    "type": "STRING",
                    "description": "Primeiro mes afetado, formato AAAA-MM, dentro do periodo de dados.",
                },
                "fator": _numero(
                    "Multiplicador permanente do volume de faturas a partir de mes_inicio. Faixa 0.6 a 1.3. "
                    "1.0 = sem choque; 0.92 = queda de 8%; 1.10 = alta de 10%."),
            },
            "required": ["mes_inicio", "fator"],
        },
        "pressao_cmv": {
            "type": "OBJECT",
            "description": "Mudanca no custo das mercadorias vendidas (conta 4.1.01) como fracao da receita de mercadorias.",
            "properties": {
                "mes_inicio": {"type": "STRING", "description": "Primeiro mes afetado, formato AAAA-MM."},
                "pontos_percentuais": _numero(
                    "Fracao da receita somada ao CMV base (~58%). Faixa -0.05 a 0.10. "
                    "0.03 = CMV sobe 3 pontos (margem bruta cai); negativo = ganho de margem."),
            },
            "required": ["mes_inicio", "pontos_percentuais"],
        },
        "piora_credito": {
            "type": "OBJECT",
            "description": (
                "Mudanca no comportamento de pagamento das faturas EMITIDAS a partir de um mes, para "
                "alguns ratings. Multiplicadores menores que 1 representam melhora de credito."),
            "properties": {
                "mes_inicio": {"type": "STRING", "description": "Primeiro mes de emissao afetado, formato AAAA-MM."},
                "ratings_afetados": {
                    "type": "ARRAY",
                    "description": "Ratings afetados. A = melhor credito, D = pior, NR = cliente sem rating.",
                    "items": {"type": "STRING", "enum": RATINGS},
                },
                "multiplicador_inadimplencia": _numero(
                    "Multiplica prob_inadimplencia dos ratings afetados. Faixa 0.5 a 3.0."),
                "multiplicador_atraso": _numero(
                    "Multiplica atraso_medio_dias dos ratings afetados. Faixa 0.5 a 2.5."),
            },
            "required": ["mes_inicio", "ratings_afetados", "multiplicador_inadimplencia", "multiplicador_atraso"],
        },
        "perfis_pagamento": {
            "type": "OBJECT",
            "description": (
                "Perfil de pagamento por rating de credito (cobranca/clientes.rating_credito). "
                "Ratings piores devem ter inadimplencia e atraso maiores: A < B < C < D; NR entre C e D."),
            "properties": {r: _PERFIL_SCHEMA for r in RATINGS},
            "required": RATINGS,
        },
        "metas_orcamento": {
            "type": "OBJECT",
            "description": (
                "Metas do orcamento anual (planejamento/valores, versoes ORC-AAAA): multiplicador aplicado "
                "ao realizado do ano anterior. Metas otimistas geram realizado abaixo do orcado."),
            "properties": {
                "receita": _numero("Multiplicador da receita e das deducoes orcadas. Faixa 0.8 a 1.4. Ex.: 1.14 = +14%."),
                "custo": _numero("Multiplicador dos custos (CMV e custo de servicos). Faixa 0.8 a 1.4."),
                "despesa": _numero("Multiplicador das despesas operacionais. Faixa 0.8 a 1.3."),
            },
            "required": ["receita", "custo", "despesa"],
        },
        "clientes": {
            "type": "ARRAY",
            "description": "Carteira de clientes ficticios. Cada item vira uma linha em cobranca/clientes.",
            "items": {
                "type": "OBJECT",
                "properties": {
                    "razao_social": {
                        "type": "STRING",
                        "description": (
                            "Coluna clientes.razao_social: razao social PROXIMA DA REALIDADE, igual as que "
                            "aparecem num cadastro de clientes brasileiro de verdade: ramo de atividade + "
                            "sobrenome de familia, nome de santo, lugar ou regiao, + sufixo societario (Ltda, "
                            "S.A., ME, EPP). Ex.: VAREJO 'Materiais de Construcao Bortolini Ltda', 'Casa das "
                            "Tintas Santa Rita ME'; ATACADO 'Distribuidora Costa & Rezende Ltda'; INDUSTRIA "
                            "'Metalurgica Vale do Sapucai S.A.', 'Ceramica Tomazini Ltda'; SETOR_PUBLICO "
                            "'Servico Autonomo de Agua e Esgoto de Rio Claro', 'Consorcio Intermunicipal de "
                            "Saude do Alto Uruguai'. Sem nomes fantasiosos, em ingles ou genericos como "
                            "'Cliente 1' ou 'Empresa X'. Sem copiar empresas, marcas ou pessoas famosas "
                            "existentes. Coerente com segmento e UF (sobrenomes de origem alema e italiana "
                            "sao comuns no Sul, por exemplo). OBRIGATORIAMENTE UNICO: nenhum nome pode "
                            "se repetir na lista, nem com variacao de caixa, acento, pontuacao ou sufixo "
                            "(\"Agro Sul Ltda\" e \"Agro Sul S.A.\" contam como o mesmo nome). Varie o "
                            "nucleo do nome (ramo + elemento geografico, botanico, historico etc.). "
                            "NAO informe CNPJ: o motor gera um CNPJ valido e unico para cada cliente."),
                    },
                    "segmento": {
                        "type": "STRING",
                        "enum": list(SEGMENTOS),
                        "description": (
                            "Coluna clientes.segmento. Define o prazo de pagamento (clientes.prazo_padrao_dias): "
                            "VAREJO 30 dias, ATACADO 45, INDUSTRIA 60, SETOR_PUBLICO 90. INDUSTRIA e "
                            "SETOR_PUBLICO tambem compram servicos. SETOR_PUBLICO paga com ~25 dias extras de atraso."),
                    },
                    "uf": {
                        "type": "STRING",
                        "enum": UFS_VALIDAS,
                        "description": (
                            "Coluna clientes.uf: sigla do estado. UFs do Sudeste (SP, RJ, MG, ES) sao "
                            "atendidas pelo centro de custo CC-100; as demais pelo CC-110."),
                    },
                    "rating_credito": {
                        "type": "STRING",
                        "enum": RATINGS,
                        "description": (
                            "Coluna clientes.rating_credito: A (melhor) a D (pior); NR = sem rating "
                            "(gravado como nulo na origem). Define o limite_credito e o perfil de pagamento."),
                    },
                },
                "required": ["razao_social", "segmento", "uf", "rating_credito"],
            },
        },
    },
    "required": ["empresa", "narrativa", "crescimento_mensal", "sazonalidade", "volume_faturas_mes",
                 "ticket_medio", "choque_vendas", "pressao_cmv", "piora_credito", "perfis_pagamento",
                 "metas_orcamento", "clientes"],
}

INSTRUCAO_SISTEMA_GEMINI = """\
Voce e um analista senior de FP&A e de credito de uma distribuidora brasileira
FICTICIA. Sua tarefa e criar um CENARIO DE NEGOCIO plausivel e internamente
coerente. Voce NAO gera os registros: um motor deterministico usa o seu cenario
para gerar as tabelas abaixo, e as conciliacoes contabeis dependem disso.

Tabelas que o motor gera a partir do cenario (para voce entender o efeito):
- cobranca/clientes: cliente_id, cnpj (gerado pelo motor, com digitos
  verificadores validos e unico), razao_social, segmento, uf, rating_credito,
  limite_credito (derivado do rating), prazo_padrao_dias (derivado do segmento).
- cobranca/faturas: fatura_id, cliente_id, unidade_negocio_id (UN-DIST ou UN-SERV),
  centro_custo_id, data_emissao, data_vencimento (= emissao + prazo do segmento),
  valor_bruto (lognormal em torno do ticket_medio). Quantidade por mes =
  volume_faturas_mes x (1 + crescimento_mensal)^n x sazonalidade[mes] x fator do choque.
- cobranca/recebimentos: data_recebimento, valor_recebido, tipo_recebimento
  (PAGAMENTO ou BAIXA_PERDA), conforme perfis_pagamento e piora_credito.
- erp/lancamentos: razao em partidas dobradas (faturamento, recebimentos, baixas,
  impostos ~18% da receita, CMV ~58% + pressao_cmv, comissoes, fretes, folha,
  alugueis, tecnologia, depreciacao, financeiro, IR/CSLL 34% do lucro).
- planejamento/valores: orcamento = realizado do ano anterior x metas_orcamento;
  forecasts 3+9, 6+6 e 9+3 reprojetam pelo desempenho acumulado.

Regras:
- A empresa e os clientes sao FICTICIOS. Nao use nomes de empresas reais,
  marcas, pessoas reais ou CNPJs. Invente razoes sociais brasileiras verossimeis
  (ex.: "Comercial Ipe Amarelo Ltda", "Metalurgica Vale do Sapucai S.A.").
- OS NOMES TEM QUE SER PROXIMOS DA REALIDADE: devem parecer tirados de um
  cadastro real de uma distribuidora brasileira. Use os padroes do mercado:
  ramo de atividade ("Comercial", "Materiais de Construcao", "Distribuidora",
  "Atacadista", "Metalurgica", "Ceramica", "Madeireira", "Ferragens") seguido de
  sobrenome de familia ("Oliveira", "Bortolini", "Costa & Rezende",
  "Almeida & Filhos"), nome de santo ("Santa Rita", "Sao Jorge") ou de lugar e
  regiao ("Vale do Sapucai", "Alto Uruguai"), e o sufixo societario. Para o
  SETOR_PUBLICO use orgaos como "Servico Autonomo de Agua e Esgoto de ...",
  "Consorcio Intermunicipal de Saude do ...", "Companhia de Habitacao de ...".
  Proibido: nomes inventados que soam artificiais, em ingles, com numeracao
  ("Cliente 01") ou genericos ("Empresa ABC").
- NADA PODE SE REPETIR: cada razao social da lista de clientes e unica, inclusive
  ignorando caixa, acentos, pontuacao e o sufixo societario. Nomes repetidos sao
  descartados pelo motor e reduzem a carteira. Nao reutilize o mesmo nucleo de
  nome trocando apenas o sufixo (Ltda / S.A. / ME) ou o ramo.
- Nao gere CNPJ: o motor cria um CNPJ ficticio, com digitos verificadores
  validos (modulo 11) e unico por cliente.
- O periodo de dados vai de {inicio} ate {fim}. Datas de inicio de choques e da
  piora de credito devem estar nesse periodo, no formato AAAA-MM.
- Respeite as faixas descritas em cada campo do schema (valores fora delas sao
  cortados no limite).
- Custos fixos mensais sao de aproximadamente R$ 1,3 milhao. Para a empresa ser
  viavel, a receita bruta mensal inicial (volume x ticket, somando distribuicao e
  servicos) deve ficar entre R$ 3 e R$ 8 milhoes.
- Coerencia de credito: ratings piores tem inadimplencia e atraso maiores. A
  inadimplencia media ponderada da carteira deve ficar abaixo de 8%, para que a
  empresa continue solvente.
- Gere exatamente {qtd_clientes} clientes, com distribuicao realista de segmentos
  (cerca de 45% VAREJO, 25% ATACADO, 20% INDUSTRIA, 10% SETOR_PUBLICO), UFs
  (concentracao no Sudeste, principalmente SP) e ratings (maioria A e B, poucos
  D e NR). Razoes sociais unicas.
- A narrativa (3 a 6 frases, em portugues) deve explicar a historia do cenario e
  ser coerente com os numeros.
"""


MODELOS_GEMINI_PADRAO = "gemini-3.5-flash,gemini-flash-latest,gemini-flash-lite-latest"


def gerar_cenario_gemini(instrucao: str | None, data_corte: date, qtd_clientes: int,
                         modelo: str, tentativas: int = 2, timeout: int = 300) -> dict[str, Any]:
    """Pede ao Gemini um cenario de negocio em JSON (structured output).

    A chave e lida de GEMINI_API_KEY e enviada no cabecalho x-goog-api-key (nunca
    na URL, para nao aparecer em logs de proxy).
    """
    chave = os.environ.get("GEMINI_API_KEY", "").strip()
    if not chave:
        raise RuntimeError("GEMINI_API_KEY nao definida. Configure no .env ou no ambiente.")

    sistema = INSTRUCAO_SISTEMA_GEMINI.format(inicio=DATA_INICIO.isoformat(), fim=data_corte.isoformat(),
                                              qtd_clientes=qtd_clientes)
    pedido = ("Crie um cenario novo e diferente do tipico. "
              + (f"Direcionamento do usuario: {instrucao}" if instrucao else
                 "Escolha livremente uma historia interessante para analise de FP&A e credito."))
    corpo = {
        "systemInstruction": {"parts": [{"text": sistema}]},
        "contents": [{"role": "user", "parts": [{"text": pedido}]}],
        "generationConfig": {
            "responseMimeType": "application/json",
            "responseSchema": SCHEMA_CENARIO_GEMINI,
            "temperature": 1.0,
        },
    }
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{modelo}:generateContent"
    requisicao = urllib.request.Request(
        url,
        data=json.dumps(corpo).encode("utf-8"),
        headers={"Content-Type": "application/json", "x-goog-api-key": chave},
        method="POST",
    )

    ultimo_erro: Exception | None = None
    for tentativa in range(1, tentativas + 1):
        try:
            with urllib.request.urlopen(requisicao, timeout=timeout) as resposta:
                dados = json.load(resposta)
            partes = dados["candidates"][0]["content"]["parts"]
            texto = "".join(p.get("text", "") for p in partes if not p.get("thought"))
            cenario = json.loads(texto)
            uso = dados.get("usageMetadata", {})
            print(f"[gemini] modelo={modelo} tokens_entrada={uso.get('promptTokenCount')} "
                  f"tokens_saida={uso.get('candidatesTokenCount')}")
            return cenario
        except urllib.error.HTTPError as erro:
            detalhe = erro.read().decode("utf-8", errors="replace")[:300]
            ultimo_erro = RuntimeError(f"HTTP {erro.code}: {detalhe}")
            if erro.code not in (429, 500, 502, 503, 504):
                break
        except (urllib.error.URLError, TimeoutError, KeyError, IndexError, json.JSONDecodeError) as erro:
            ultimo_erro = erro
        espera = 5 * tentativa
        print(f"[gemini] tentativa {tentativa} falhou ({ultimo_erro}); nova tentativa em {espera}s")
        relogio.sleep(espera)
    raise RuntimeError(f"Falha ao obter cenario do Gemini: {ultimo_erro}")


# ---------------------------------------------------------------------------
# Utilitarios de data
# ---------------------------------------------------------------------------

def ultimo_dia_mes(d: date) -> date:
    """Retorna o ultimo dia do mes de `d`."""
    proximo = d.replace(day=28) + timedelta(days=4)
    return proximo - timedelta(days=proximo.day)


def meses_entre(inicio: date, fim: date) -> list[date]:
    """Lista com o primeiro dia de cada mes entre `inicio` e `fim` (inclusive)."""
    atual = inicio.replace(day=1)
    meses = []
    while atual <= fim:
        meses.append(atual)
        atual = ultimo_dia_mes(atual) + timedelta(days=1)
    return meses


def primeiro_dia(texto_mes: str) -> date:
    return datetime.strptime(texto_mes, "%Y-%m").date()


def dia_util_anterior(d: date) -> date:
    """Recua ate o dia util (segunda a sexta) mais proximo."""
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def escolha_ponderada(rng: random.Random, opcoes: list[tuple]) -> Any:
    """Escolhe o primeiro elemento de uma tupla (valor, peso)."""
    valores = [o[0] for o in opcoes]
    pesos = [o[1] for o in opcoes]
    return rng.choices(valores, weights=pesos, k=1)[0]


# ---------------------------------------------------------------------------
# Cambio
# ---------------------------------------------------------------------------

class Cambio:
    """Serie diaria de USD/BRL (somente dias uteis) com consulta "as of"."""

    def __init__(self, rng: random.Random, inicio: date, fim: date) -> None:
        self.linhas: list[tuple] = []
        self._por_data: dict[date, float] = {}
        taxa = 4.92
        d = inicio - timedelta(days=15)
        while d <= fim + timedelta(days=15):
            if d.weekday() < 5:
                taxa *= math.exp(rng.gauss(0.00012, 0.0068))
                venda = round(taxa, 4)
                compra = round(taxa - 0.0006, 4)
                self.linhas.append((d.isoformat(), "USD", compra, venda))
                self._por_data[d] = venda
            d += timedelta(days=1)

    def taxa_venda(self, moeda: str, d: date) -> float:
        """Taxa de venda vigente na data (ultima cotacao disponivel <= d).

        E exatamente a mesma regra do ASOF JOIN usado no modelo dbt
        int_lancamentos_convertidos, o que garante que as conciliacoes fechem.
        """
        if moeda == "BRL":
            return 1.0
        atual = d
        while atual not in self._por_data:
            atual -= timedelta(days=1)
        return self._por_data[atual]


# ---------------------------------------------------------------------------
# Razao contabil
# ---------------------------------------------------------------------------

class Razao:
    """Acumula lancamentos em partidas dobradas e agregados auxiliares.

    Cada chamada a `lancar` gera duas linhas (debito e credito) com o mesmo valor.
    Os agregados `natural_por_chave` e `lair_por_mes` sao usados depois para gerar
    o IR/CSLL e os valores de orcamento e forecast.
    """

    def __init__(self, rng: random.Random, cambio: Cambio, data_corte: date) -> None:
        self.rng = rng
        self.cambio = cambio
        self.data_corte = data_corte
        self.linhas: list[tuple] = []
        self.sequencia = 0
        # (ano, mes, conta, centro_custo) -> valor natural em BRL (positivo = saldo na natureza)
        self.natural_por_chave: dict[tuple, float] = defaultdict(float)
        # (ano, mes) -> resultado antes do IR (credito - debito das contas de resultado)
        self.lair_por_mes: dict[tuple, float] = defaultdict(float)

    def lancar(
        self,
        data_competencia: date,
        conta_debito: str,
        conta_credito: str,
        centro_custo: str,
        valor: float,
        origem: str,
        historico: str,
        documento: str | None = None,
        moeda: str = "BRL",
        data_lancamento: date | None = None,
        status: str = "POSTADO",
    ) -> str:
        valor = round(valor, 2)
        if valor <= 0:
            return ""
        self.sequencia += 1
        lancamento_id = f"LC{self.sequencia:08d}"
        data_lancamento = data_lancamento or data_competencia
        # O lancamento nao pode ser carregado depois de alguns dias apos a data de corte.
        limite = self.data_corte + timedelta(days=6)
        if data_lancamento > limite:
            data_lancamento = limite
        carregado_em = datetime.combine(data_lancamento + timedelta(days=1), time(2, 0))
        taxa = self.cambio.taxa_venda(moeda, data_competencia)

        for linha, (conta, tipo) in enumerate(((conta_debito, "D"), (conta_credito, "C")), start=1):
            self.linhas.append((
                lancamento_id,
                linha,
                data_lancamento.isoformat(),
                data_competencia.isoformat(),
                conta,
                centro_custo,
                tipo,
                valor,
                moeda,
                documento or "",
                origem,
                historico,
                status,
                carregado_em.isoformat(sep=" "),
                data_lancamento.strftime("%Y-%m"),
            ))
            if status != "POSTADO":
                continue
            valor_brl = valor * taxa
            chave_mes = (data_competencia.year, data_competencia.month)
            if conta in CONTAS_RESULTADO:
                sinal_dre = 1 if tipo == "C" else -1
                self.lair_por_mes[chave_mes] += sinal_dre * valor_brl
                sinal_natural = 1 if tipo == NATUREZA[conta] else -1
                self.natural_por_chave[(*chave_mes, conta, centro_custo)] += sinal_natural * valor_brl
        return lancamento_id

    def lancar_despesa(self, data_competencia, conta, contrapartida, centro_custo, valor, **kwargs) -> str:
        """Lanca respeitando a natureza: conta devedora vai a debito, credora a credito."""
        if NATUREZA[conta] == "D":
            return self.lancar(data_competencia, conta, contrapartida, centro_custo, valor, **kwargs)
        return self.lancar(data_competencia, contrapartida, conta, centro_custo, valor, **kwargs)


# ---------------------------------------------------------------------------
# Geradores por dominio (motor deterministico)
# ---------------------------------------------------------------------------

def _completar_cliente(rng: random.Random, indice: int, nome: str, segmento: str, uf: str,
                       rating: str, cnpj: str) -> dict:
    uf_bruta = uf.lower() if rng.random() < 0.05 else uf  # sujeira proposital
    if rng.random() < 0.04:
        nome = f"  {nome}   "  # sujeira proposital
    # Na origem o CNPJ vem com mascara (00.000.000/0001-00) em ~85% dos casos e
    # so com digitos no restante: o staging normaliza para 14 posicoes.
    cnpj_bruto = formatar_cnpj(cnpj) if rng.random() < 0.85 else cnpj
    return {
        "cliente_id": f"CLI-{indice:04d}",
        "cnpj": cnpj_bruto,
        "cnpj_limpo": cnpj,
        "razao_social": nome,
        "segmento": segmento,
        "uf": uf_bruta,
        "uf_limpa": uf,
        "rating_credito": rating,
        "limite_credito": float(LIMITE_CREDITO[rating] * rng.uniform(0.7, 1.3)),
        "prazo_padrao_dias": SEGMENTOS[segmento][1],
        "data_cadastro": DATA_INICIO - timedelta(days=rng.randint(30, 2400)),
        "compra_servicos": segmento in ("INDUSTRIA", "SETOR_PUBLICO") or rng.random() < 0.12,
    }


def gerar_razao_social(rng: random.Random, segmento: str, chaves_usadas: set[str]) -> str:
    """Monta uma razao social verossimil e ainda nao usada para o segmento.

    Padroes (sorteados):
      - ramo + sobrenome                 "Madeireira Bortolini Ltda"
      - ramo + sobrenome & sobrenome     "Distribuidora Costa & Rezende Ltda"
      - ramo + sobrenome & Filhos        "Comercial Oliveira & Filhos ME"
      - ramo + nucleo                    "Metalurgica Vale do Sapucai S.A."
      - setor publico: orgao + de + nucleo "Consorcio Intermunicipal de Saude do Alto Uruguai"
    A unicidade usa chave_nome_empresa (ignora caixa, acento e sufixo).
    """
    for _ in range(10_000):
        ramo = rng.choice(RAMOS_POR_SEGMENTO[segmento])
        if segmento == "SETOR_PUBLICO":
            nucleo = rng.choice(NUCLEOS_NOME)
            artigo = "do" if nucleo.startswith(("Vale", "Alto", "Litoral", "Planalto", "Cerrado", "Pantanal",
                                                 "Agreste", "Sertao", "Triangulo")) else "de"
            nome = f"{ramo} {artigo} {nucleo}"
        else:
            padrao = rng.random()
            if padrao < 0.35:
                nucleo = rng.choice(SOBRENOMES)
            elif padrao < 0.55:
                a, b = rng.sample(SOBRENOMES, 2)
                nucleo = f"{a} & {b}"
            elif padrao < 0.65:
                nucleo = f"{rng.choice(SOBRENOMES)} & Filhos"
            else:
                nucleo = rng.choice(NUCLEOS_NOME)
            sufixo = escolha_ponderada(rng, SUFIXOS_POR_SEGMENTO[segmento])
            nome = f"{ramo} {nucleo} {sufixo}".strip()
        chave = chave_nome_empresa(nome)
        if chave not in chaves_usadas:
            chaves_usadas.add(chave)
            return nome
    raise RuntimeError("combinacoes de razao social esgotadas: amplie SOBRENOMES/NUCLEOS_NOME")


def gerar_clientes(rng: random.Random, cenario: dict) -> list[dict]:
    """Clientes do cenario (ex.: nomes criados pelo Gemini) ou gerados proceduralmente.

    Em ambos os casos o CNPJ e gerado aqui, valido e unico. Os CNPJs usam um rng
    proprio, derivado do rng principal, para que a sequencia de sorteios das
    faturas e recebimentos nao dependa de quantas tentativas o CNPJ precisou.
    """
    rng_cnpj = random.Random(rng.getrandbits(64))
    raizes_usadas: set[str] = set()
    if cenario["clientes"]:
        clientes = [_completar_cliente(rng, i, c["razao_social"], c["segmento"], c["uf"], c["rating_credito"],
                                       gerar_cnpj(rng_cnpj, raizes_usadas))
                    for i, c in enumerate(cenario["clientes"], start=1)]
    else:
        clientes = []
        # Os nomes usam um rng proprio pelo mesmo motivo dos CNPJs.
        rng_nome = random.Random(rng.getrandbits(64))
        chaves_nomes: set[str] = set()
        for i in range(1, QTD_CLIENTES_PROCEDURAIS + 1):
            segmento = escolha_ponderada(rng, [(s, p[0]) for s, p in SEGMENTOS.items()])
            rating = escolha_ponderada(rng, RATINGS_PESOS)
            uf = escolha_ponderada(rng, UFS_PESOS)
            nome = gerar_razao_social(rng_nome, segmento, chaves_nomes)
            clientes.append(_completar_cliente(rng, i, nome, segmento, uf, rating,
                                               gerar_cnpj(rng_cnpj, raizes_usadas)))
    # Salvaguarda final: nenhum CNPJ ou razao social repetidos e todo CNPJ valido.
    assert len({c["cnpj_limpo"] for c in clientes}) == len(clientes), "CNPJ repetido"
    assert len({chave_nome_empresa(c["razao_social"]) for c in clientes}) == len(clientes), "nome repetido"
    assert all(cnpj_valido(c["cnpj"]) for c in clientes), "CNPJ com digito verificador invalido"
    # Garante pelo menos um cliente apto a comprar servicos.
    if not any(c["compra_servicos"] for c in clientes):
        clientes[0]["compra_servicos"] = True
    return clientes


def gerar_faturas(rng: random.Random, cenario: dict, clientes: list[dict], meses: list[date],
                  data_corte: date) -> list[dict]:
    clientes_servicos = [c for c in clientes if c["compra_servicos"]] or clientes
    inicio_choque = primeiro_dia(cenario["choque_vendas"]["mes_inicio"])
    volume = cenario["volume_faturas_mes"]
    ticket = cenario["ticket_medio"]
    # O volume do cenario e calibrado para 420 clientes; com outra quantidade o
    # volume por cliente muda, mas o volume total da empresa nao.
    faturas = []
    sequencia = 0
    for indice, mes in enumerate(meses):
        fator = ((1 + cenario["crescimento_mensal"]) ** indice) * cenario["sazonalidade"][mes.month - 1]
        if mes >= inicio_choque:
            fator *= cenario["choque_vendas"]["fator"]
        quantidade_dist = max(1, int(round(volume["distribuicao"] * fator * rng.uniform(0.95, 1.05))))
        quantidade_serv = max(1, int(round(volume["servicos"] * fator * rng.uniform(0.90, 1.10))))
        fim_mes = min(ultimo_dia_mes(mes), data_corte)
        dias_no_mes = (fim_mes - mes).days
        for unidade, quantidade, ticket_medio, base in (
            ("UN-DIST", quantidade_dist, ticket["distribuicao"], clientes),
            ("UN-SERV", quantidade_serv, ticket["servicos"], clientes_servicos),
        ):
            for _ in range(quantidade):
                sequencia += 1
                cliente = rng.choice(base)
                emissao = mes + timedelta(days=rng.randint(0, dias_no_mes))
                vencimento = emissao + timedelta(days=cliente["prazo_padrao_dias"])
                # lognormal com media aproximada igual ao ticket medio
                valor = round(rng.lognormvariate(math.log(ticket_medio) - 0.15, 0.55), 2)
                if unidade == "UN-SERV":
                    centro_custo = "CC-200"
                elif cliente["uf_limpa"] in UFS_SUDESTE:
                    centro_custo = "CC-100"
                else:
                    centro_custo = "CC-110"
                faturas.append({
                    "fatura_id": f"FT-{sequencia:07d}",
                    "cliente_id": cliente["cliente_id"],
                    "unidade_negocio_id": unidade,
                    "centro_custo_id": centro_custo,
                    "data_emissao": emissao,
                    "data_vencimento": vencimento,
                    "valor_bruto": valor,
                    "moeda": "BRL",
                    "_extraido_em": datetime.combine(emissao + timedelta(days=1), time(3, 30)),
                    "_cliente": cliente,
                })
    return faturas


def gerar_recebimentos(rng: random.Random, cenario: dict, faturas: list[dict], data_corte: date) -> list[dict]:
    recebimentos = []
    sequencia = 0
    piora = cenario["piora_credito"]
    inicio_piora = primeiro_dia(piora["mes_inicio"])

    def registrar(fatura, data_recebimento, valor, tipo):
        nonlocal sequencia
        if data_recebimento > data_corte or valor <= 0:
            return
        sequencia += 1
        meio = "BAIXA_CONTABIL" if tipo == "BAIXA_PERDA" else escolha_ponderada(
            rng, [("PIX", 45), ("BOLETO", 40), ("TED", 15)])
        recebimentos.append({
            "recebimento_id": f"RC-{sequencia:07d}",
            "fatura_id": fatura["fatura_id"],
            "data_recebimento": data_recebimento,
            "valor_recebido": round(valor, 2),
            "tipo_recebimento": tipo,
            "meio_pagamento": meio,
        })

    for fatura in faturas:
        cliente = fatura["_cliente"]
        rating = cliente["rating_credito"]
        perfil = cenario["perfis_pagamento"][rating]
        prob_default = perfil["prob_inadimplencia"]
        atraso_medio = perfil["atraso_medio_dias"] + SEGMENTOS[cliente["segmento"]][2]
        desvio = perfil["desvio_padrao_dias"]
        # Piora de credito: emissoes a partir do mes de inicio, para os ratings afetados.
        if fatura["data_emissao"] >= inicio_piora and rating in piora["ratings_afetados"]:
            prob_default = min(prob_default * piora["multiplicador_inadimplencia"], 0.5)
            atraso_medio = atraso_medio * piora["multiplicador_atraso"]
            desvio = desvio * (1 + (piora["multiplicador_atraso"] - 1) / 2)

        valor = fatura["valor_bruto"]
        vencimento = fatura["data_vencimento"]

        if rng.random() < prob_default:
            # Inadimplente: talvez pague uma parte, o resto e baixado como perda apos 365 dias.
            pago = 0.0
            if rng.random() < 0.25:
                pago = round(valor * rng.uniform(0.15, 0.45), 2)
                registrar(fatura, vencimento + timedelta(days=rng.randint(20, 120)), pago, "PAGAMENTO")
            registrar(fatura, vencimento + timedelta(days=365), round(valor - pago, 2), "BAIXA_PERDA")
            continue

        # Atraso limitado a 300 dias: titulos adimplentes sao pagos antes da baixa por perda.
        atraso = min(max(int(rng.gauss(atraso_medio, max(desvio, 1))), -15), 300)
        data_pagamento = max(vencimento + timedelta(days=atraso), fatura["data_emissao"] + timedelta(days=1))
        if rng.random() < 0.08:
            primeira = round(valor * rng.uniform(0.35, 0.65), 2)
            registrar(fatura, data_pagamento, primeira, "PAGAMENTO")
            registrar(fatura, data_pagamento + timedelta(days=rng.randint(20, 60)),
                      round(valor - primeira, 2), "PAGAMENTO")
        else:
            registrar(fatura, data_pagamento, valor, "PAGAMENTO")
    return recebimentos


def gerar_razao(
    rng: random.Random,
    cenario: dict,
    cambio: Cambio,
    meses: list[date],
    faturas: list[dict],
    recebimentos: list[dict],
    data_corte: date,
) -> Razao:
    razao = Razao(rng, cambio, data_corte)
    faturas_por_id = {f["fatura_id"]: f for f in faturas}
    inicio_pressao_cmv = primeiro_dia(cenario["pressao_cmv"]["mes_inicio"])

    # 1) Faturamento: D Contas a Receber / C Receita Bruta
    receita_mes_cc: dict[tuple, float] = defaultdict(float)
    for f in faturas:
        conta_receita = "3.1.01" if f["unidade_negocio_id"] == "UN-DIST" else "3.1.02"
        razao.lancar(f["data_emissao"], "1.1.02", conta_receita, f["centro_custo_id"], f["valor_bruto"],
                     origem="FATURAMENTO", historico=f"Faturamento {f['fatura_id']}",
                     documento=f["fatura_id"])
        receita_mes_cc[(f["data_emissao"].replace(day=1), conta_receita, f["centro_custo_id"])] += f["valor_bruto"]

    # 2) Cobranca: recebimentos e baixas por perda
    for r in recebimentos:
        f = faturas_por_id[r["fatura_id"]]
        if r["tipo_recebimento"] == "BAIXA_PERDA":
            razao.lancar(r["data_recebimento"], "5.2.05", "1.1.02", "CC-320", r["valor_recebido"],
                         origem="COBRANCA", historico=f"Baixa por perda {f['fatura_id']}",
                         documento=r["recebimento_id"])
        else:
            razao.lancar(r["data_recebimento"], "1.1.01", "1.1.02", f["centro_custo_id"], r["valor_recebido"],
                         origem="COBRANCA", historico=f"Recebimento {f['fatura_id']}",
                         documento=r["recebimento_id"])

    # 3) Lancamentos de fechamento proporcionais a receita (por mes e centro de custo)
    for mes in meses:
        fim_mes = min(ultimo_dia_mes(mes), data_corte)
        data_fechamento = fim_mes + timedelta(days=rng.randint(1, 4))
        pressao_cmv = cenario["pressao_cmv"]["pontos_percentuais"] if mes >= inicio_pressao_cmv else 0.0
        frete_total = 0.0
        for (mes_chave, conta_receita, cc), receita in receita_mes_cc.items():
            if mes_chave != mes:
                continue
            kwargs = dict(origem="FECHAMENTO", data_lancamento=data_fechamento)
            if conta_receita == "3.1.01":
                razao.lancar_despesa(fim_mes, "3.2.01", "2.1.02", cc, receita * 0.1825,
                                     historico="ICMS PIS COFINS sobre vendas", **kwargs)
                razao.lancar_despesa(fim_mes, "3.2.02", "2.1.04", cc, receita * rng.uniform(0.010, 0.022),
                                     historico="Devolucoes do mes", **kwargs)
                razao.lancar_despesa(fim_mes, "4.1.01", "1.1.03", cc,
                                     receita * max(rng.uniform(0.565, 0.595) + pressao_cmv, 0.30),
                                     historico="Baixa de estoque CMV", **kwargs)
                razao.lancar_despesa(fim_mes, "5.1.02", "2.1.03", cc, receita * 0.025,
                                     historico="Provisao de comissoes", **kwargs)
                frete_total += receita * rng.uniform(0.028, 0.034)
            else:
                razao.lancar_despesa(fim_mes, "3.2.01", "2.1.02", cc, receita * 0.1425,
                                     historico="ISS PIS COFINS sobre servicos", **kwargs)
                razao.lancar_despesa(fim_mes, "4.1.02", "2.1.03", cc, receita * rng.uniform(0.42, 0.47),
                                     historico="Custo da equipe tecnica alocada", **kwargs)
        razao.lancar_despesa(fim_mes, "5.1.04", "2.1.01", "CC-120", frete_total,
                             historico="Fretes de distribuicao", origem="FECHAMENTO",
                             data_lancamento=data_fechamento)

    # 4) Despesas recorrentes
    for indice, mes in enumerate(meses):
        fim_mes = min(ultimo_dia_mes(mes), data_corte)
        anos_desde_inicio = mes.year - DATA_INICIO.year
        for conta, cc, base, moeda, contrapartida, comportamento in DESPESAS_RECORRENTES:
            if comportamento == "folha":
                reajustes = anos_desde_inicio + (1 if mes.month >= 5 else 0)
                valor = base * (1.06 ** reajustes) * rng.uniform(0.98, 1.03)
                razao.lancar_despesa(dia_util_anterior(fim_mes), conta, contrapartida, cc, valor,
                                     origem="FOLHA", historico="Folha de pagamento e encargos")
                continue
            if comportamento == "fixo":
                valor = base * (1.045 ** anos_desde_inicio) * rng.uniform(0.99, 1.01)
            elif comportamento == "marketing":
                valor = base * (1.6 if mes.month >= 10 else 1.0) * rng.uniform(0.85, 1.20)
            else:
                valor = base * (1.0 + 0.004 * indice) * rng.uniform(0.80, 1.25)

            # Divide o valor do mes em 1 a 4 documentos com datas dentro do mes.
            partes = rng.randint(1, 4)
            pesos = [rng.random() + 0.2 for _ in range(partes)]
            soma = sum(pesos)
            for peso in pesos:
                dia = mes + timedelta(days=rng.randint(0, (fim_mes - mes).days))
                documento = f"NF-ENT-{rng.randint(100000, 999999)}"
                razao.lancar_despesa(dia, conta, contrapartida, cc, valor * peso / soma,
                                     moeda=moeda, origem="CONTAS_A_PAGAR",
                                     historico="Documento de fornecedor", documento=documento)

                # Ruido operacional: rascunhos cancelados e estornos (soma liquida zero).
                sorteio = rng.random()
                if sorteio < 0.006:
                    razao.lancar_despesa(dia, conta, contrapartida, cc, valor * peso / soma * 1.37,
                                         moeda=moeda, origem="CONTAS_A_PAGAR", status="CANCELADO",
                                         historico="Rascunho cancelado", documento=documento)
                elif sorteio < 0.010:
                    valor_errado = valor * peso / soma * 0.5
                    original = razao.lancar_despesa(dia, conta, contrapartida, cc, valor_errado, moeda=moeda,
                                                    origem="CONTAS_A_PAGAR", documento=documento,
                                                    historico="Lancamento em duplicidade")
                    # estorno: inverte debito e credito
                    if NATUREZA[conta] == "D":
                        razao.lancar(dia, contrapartida, conta, cc, valor_errado, moeda=moeda,
                                     origem="AJUSTE", historico=f"Estorno de {original}", documento=documento)
                    else:
                        razao.lancar(dia, conta, contrapartida, cc, valor_errado, moeda=moeda,
                                     origem="AJUSTE", historico=f"Estorno de {original}", documento=documento)

    # 5) IRPJ/CSLL: 34% sobre o resultado antes do IR, quando positivo
    for mes in meses:
        fim_mes = min(ultimo_dia_mes(mes), data_corte)
        lair = razao.lair_por_mes[(mes.year, mes.month)]
        if lair > 0:
            razao.lancar_despesa(fim_mes, "7.1.01", "2.1.02", "CC-320", lair * 0.34,
                                 origem="FECHAMENTO", historico="Provisao de IRPJ e CSLL",
                                 data_lancamento=fim_mes + timedelta(days=5))
    return razao


def gerar_planejamento(rng: random.Random, cenario: dict, razao: Razao,
                       data_corte: date) -> tuple[list[tuple], list[tuple]]:
    """Gera versoes e valores de orcamento (ORC) e forecast (FCST).

    Orcamento do ano Y: realizado do ano Y-1 por conta e centro de custo, com as
    metas de crescimento do cenario e sazonalidade suavizada.
    Forecast Y com corte no mes m: meses 1..m = realizado; meses m+1..12 = orcamento
    ajustado pela relacao realizado/orcado acumulada ate o corte (run rate).
    """
    versoes: list[tuple] = []
    valores: list[tuple] = []
    metas = cenario["metas_orcamento"]
    crescimento = {
        "RECEITA": metas["receita"], "DEDUCAO": metas["receita"], "CUSTO": metas["custo"],
        "DESPESA": metas["despesa"], "FINANCEIRO": 1.03, "TRIBUTO": metas["receita"],
    }
    grupo = {c[0]: c[3] for c in PLANO_CONTAS}
    anos_planejados = [a for a in (2025, 2026) if date(a - 1, 12, 31) <= data_corte]

    def exportado(d: date) -> str:
        return datetime.combine(d, time(18, 0)).isoformat(sep=" ")

    for ano in anos_planejados:
        # ---------- Orcamento ----------
        versao_orc = f"ORC-{ano}"
        data_aprov = date(ano - 1, 12, 15)
        versoes.append((versao_orc, "ORCAMENTO", ano, 0, f"Orcamento anual {ano}", "APROVADO",
                        data_aprov.isoformat(), "Conselho de Administracao"))
        chaves_ano_anterior = {(k[2], k[3]) for k in razao.natural_por_chave if k[0] == ano - 1}
        orcado: dict[tuple, float] = {}
        for conta, cc in sorted(chaves_ano_anterior):
            mensal = [razao.natural_por_chave.get((ano - 1, m, conta, cc), 0.0) for m in range(1, 13)]
            total = sum(mensal)
            if abs(total) < 1:
                continue
            for m in range(1, 13):
                participacao = mensal[m - 1] / total
                valor = total * crescimento[grupo[conta]] * (0.5 / 12 + 0.5 * participacao)
                valor *= rng.uniform(0.98, 1.02)
                orcado[(m, conta, cc)] = round(valor, 2)
                valores.append((versao_orc, date(ano, m, 1).isoformat(), conta.replace(".", ""), cc,
                                round(valor, 2), exportado(data_aprov)))

        # ---------- Forecasts (3+9, 6+6, 9+3) ----------
        for corte in (3, 6, 9):
            if ultimo_dia_mes(date(ano, corte, 1)) > data_corte:
                continue
            versao = f"FCST-{ano}-{corte:02d}"
            data_versao = date(ano, corte + 1, 10)
            versoes.append((versao, "FORECAST", ano, corte, f"Forecast {corte}+{12 - corte} de {ano}",
                            "APROVADO", data_versao.isoformat(), "Comite de FP&A"))
            chaves = {(c, cc) for (_, c, cc) in orcado} | {
                (k[2], k[3]) for k in razao.natural_por_chave if k[0] == ano and k[1] <= corte}
            for conta, cc in sorted(chaves):
                realizado_ytd = sum(razao.natural_por_chave.get((ano, m, conta, cc), 0.0) for m in range(1, corte + 1))
                orcado_ytd = sum(orcado.get((m, conta, cc), 0.0) for m in range(1, corte + 1))
                razao_run_rate = realizado_ytd / orcado_ytd if abs(orcado_ytd) > 1 else 1.0
                razao_run_rate = min(max(razao_run_rate, 0.75), 1.25)
                for m in range(1, 13):
                    if m <= corte:
                        valor = razao.natural_por_chave.get((ano, m, conta, cc), 0.0)
                    else:
                        valor = orcado.get((m, conta, cc), 0.0) * razao_run_rate * rng.uniform(0.99, 1.01)
                    if abs(valor) < 0.005:
                        continue
                    valores.append((versao, date(ano, m, 1).isoformat(), conta.replace(".", ""), cc,
                                    round(valor, 2), exportado(data_versao)))

    # Versao em rascunho que NAO pode aparecer nos marts (teste dbt garante isso).
    ano_rascunho = anos_planejados[-1] if anos_planejados else 2026
    versoes.append((f"FCST-{ano_rascunho}-10-RASCUNHO", "FORECAST", ano_rascunho, 10,
                    "Simulacao em andamento (nao aprovada)", "RASCUNHO", None, None))
    for m in range(11, 13):
        valores.append((f"FCST-{ano_rascunho}-10-RASCUNHO", date(ano_rascunho, m, 1).isoformat(), "3101",
                        "CC-100", 9_999_999.99, exportado(data_corte)))
    return versoes, valores


# ---------------------------------------------------------------------------
# Escrita em Parquet
# ---------------------------------------------------------------------------

def gravar_parquet(con: duckdb.DuckDBPyConnection, linhas: list[tuple], colunas: dict[str, str],
                   destino: Path, temporario: Path, particionar_por: str | None = None) -> int:
    """Grava `linhas` em Parquet com os tipos de `colunas` (nome -> tipo DuckDB).

    Usa um CSV temporario como meio de transporte porque e rapido, nao exige pandas
    e permite declarar os tipos de forma explicita na leitura.
    """
    arquivo_csv = temporario / f"{destino.stem}.csv"
    with arquivo_csv.open("w", newline="", encoding="utf-8") as fh:
        escritor = csv.writer(fh)
        escritor.writerow(list(colunas))
        for linha in linhas:
            escritor.writerow(["" if v is None else v for v in linha])

    colunas_sql = "{" + ", ".join(f"'{nome}': '{tipo}'" for nome, tipo in colunas.items()) + "}"
    leitura = (f"select * from read_csv('{arquivo_csv.as_posix()}', header = true, "
               f"columns = {colunas_sql}, nullstr = '')")
    if particionar_por:
        if destino.exists():
            shutil.rmtree(destino)
        destino.mkdir(parents=True, exist_ok=True)
        con.execute(f"copy ({leitura}) to '{destino.as_posix()}' "
                    f"(format parquet, partition_by ({particionar_por}), overwrite_or_ignore true)")
    else:
        destino.parent.mkdir(parents=True, exist_ok=True)
        con.execute(f"copy ({leitura}) to '{destino.as_posix()}' (format parquet)")
    return len(linhas)


# ---------------------------------------------------------------------------
# Programa principal
# ---------------------------------------------------------------------------

def obter_cenario(args: argparse.Namespace) -> tuple[dict[str, Any], list[str]]:
    if args.cenario:
        bruto = json.loads(Path(args.cenario).read_text(encoding="utf-8"))
        print(f"[gerador] cenario carregado de {args.cenario}")
        return validar_cenario(bruto)
    if args.gemini:
        # GEMINI_MODEL aceita uma lista separada por virgulas: os modelos sao
        # tentados em ordem (util quando um modelo responde 503 por alta demanda).
        modelos = [m.strip() for m in os.environ.get("GEMINI_MODEL", MODELOS_GEMINI_PADRAO).split(",") if m.strip()]
        ultimo_erro: Exception | None = None
        for modelo in modelos:
            print(f"[gerador] solicitando cenario ao Gemini ({modelo})...")
            try:
                bruto = gerar_cenario_gemini(args.instrucao, args.data_corte, args.clientes_gemini, modelo)
                bruto["origem"] = f"gemini:{modelo}"
                if args.instrucao:
                    bruto["instrucao_usuario"] = args.instrucao
                cenario, ajustes = validar_cenario(bruto)
                cenario["instrucao_usuario"] = args.instrucao
                return cenario, ajustes
            except Exception as erro:  # noqa: BLE001 - tenta o proximo modelo
                ultimo_erro = erro
                print(f"[gerador] modelo {modelo} indisponivel: {str(erro)[:160]}")
        if args.exigir_gemini:
            raise RuntimeError(f"Nenhum modelo Gemini respondeu: {ultimo_erro}")
        print("[gerador] AVISO: Gemini indisponivel. Usando o cenario padrao.")
    return copy.deepcopy(CENARIO_PADRAO), []


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--saida", default=str(Path(__file__).resolve().parents[1] / "data" / "raw"),
                        help="Diretorio de destino dos arquivos Parquet (padrao: ./data/raw)")
    parser.add_argument("--semente", type=int, default=SEMENTE_PADRAO, help="Semente do motor deterministico")
    parser.add_argument("--data-corte", type=date.fromisoformat, default=DATA_CORTE_PADRAO,
                        help="Ultimo dia com dados realizados (AAAA-MM-DD)")
    parser.add_argument("--gemini", action="store_true",
                        help="Gera um cenario novo com o Google Gemini (requer GEMINI_API_KEY)")
    parser.add_argument("--instrucao", default=None,
                        help="Direcionamento em linguagem natural para o cenario do Gemini")
    parser.add_argument("--clientes-gemini", type=int, default=150,
                        help="Quantidade de clientes ficticios pedida ao Gemini (padrao: 150)")
    parser.add_argument("--exigir-gemini", action="store_true",
                        help="Falha em vez de usar o cenario padrao se o Gemini nao responder")
    parser.add_argument("--cenario", default=None,
                        help="Arquivo JSON de cenario salvo anteriormente (reproduz uma execucao)")
    args = parser.parse_args()

    saida = Path(args.saida).resolve()
    saida.mkdir(parents=True, exist_ok=True)
    cenario, ajustes = obter_cenario(args)
    rng = random.Random(args.semente)
    meses = meses_entre(DATA_INICIO, args.data_corte)

    print(f"[gerador] destino={saida} semente={args.semente} periodo={DATA_INICIO}..{args.data_corte}")
    print(f"[gerador] cenario: origem={cenario['origem']} empresa={cenario['empresa']}")
    print(f"[gerador] narrativa: {cenario['narrativa']}")
    for ajuste in ajustes[:20]:
        print(f"[gerador] ajuste de validacao: {ajuste}")

    cambio = Cambio(rng, DATA_INICIO, args.data_corte)
    clientes = gerar_clientes(rng, cenario)
    faturas = gerar_faturas(rng, cenario, clientes, meses, args.data_corte)
    recebimentos = gerar_recebimentos(rng, cenario, faturas, args.data_corte)
    razao = gerar_razao(rng, cenario, cambio, meses, faturas, recebimentos, args.data_corte)
    versoes, valores_plano = gerar_planejamento(rng, cenario, razao, args.data_corte)

    # Duplicidade proposital de ~1% das faturas (reextracao do sistema de cobranca).
    linhas_faturas = []
    for f in faturas:
        base = (f["fatura_id"], f["cliente_id"], f["unidade_negocio_id"], f["centro_custo_id"],
                f["data_emissao"].isoformat(), f["data_vencimento"].isoformat(), f["valor_bruto"],
                f["moeda"], f["_extraido_em"].isoformat(sep=" "))
        linhas_faturas.append(base)
        if rng.random() < 0.01:
            reextraido = f["_extraido_em"] + timedelta(days=rng.randint(1, 20))
            linhas_faturas.append((*base[:-1], reextraido.isoformat(sep=" ")))

    contagens: dict[str, int] = {}
    with tempfile.TemporaryDirectory() as tmp, duckdb.connect() as con:
        tmp_path = Path(tmp)
        contagens["erp/plano_contas"] = gravar_parquet(
            con,
            [(c[0], c[1], c[2], c[3], c[4], True, True) for c in PLANO_CONTAS],
            {"conta_id": "VARCHAR", "conta_descricao": "VARCHAR", "natureza": "VARCHAR",
             "grupo_contabil": "VARCHAR", "conta_sintetica": "VARCHAR",
             "aceita_lancamento": "BOOLEAN", "ativa": "BOOLEAN"},
            saida / "erp" / "plano_contas.parquet", tmp_path)

        contagens["erp/centros_custo"] = gravar_parquet(
            con,
            [(cc, nome, un, UNIDADES_NEGOCIO[un], resp, True) for cc, nome, un, resp in CENTROS_CUSTO],
            {"centro_custo_id": "VARCHAR", "centro_custo_nome": "VARCHAR", "unidade_negocio_id": "VARCHAR",
             "unidade_negocio_nome": "VARCHAR", "responsavel": "VARCHAR", "ativo": "BOOLEAN"},
            saida / "erp" / "centros_custo.parquet", tmp_path)

        contagens["erp/lancamentos"] = gravar_parquet(
            con, razao.linhas,
            {"lancamento_id": "VARCHAR", "linha": "INTEGER", "data_lancamento": "DATE",
             "data_competencia": "DATE", "conta_id": "VARCHAR", "centro_custo_id": "VARCHAR",
             "tipo_movimento": "VARCHAR", "valor": "DECIMAL(18,2)", "moeda": "VARCHAR",
             "documento_origem": "VARCHAR", "origem": "VARCHAR", "historico": "VARCHAR",
             "status": "VARCHAR", "_carregado_em": "TIMESTAMP", "ano_mes": "VARCHAR"},
            saida / "erp" / "lancamentos", tmp_path, particionar_por="ano_mes")

        contagens["cobranca/clientes"] = gravar_parquet(
            con,
            [(c["cliente_id"], c["cnpj"], c["razao_social"], c["segmento"], c["uf"],
              None if c["rating_credito"] == "NR" else c["rating_credito"],  # NR = ausente na origem
              round(c["limite_credito"], 2), c["prazo_padrao_dias"], c["data_cadastro"].isoformat())
             for c in clientes],
            {"cliente_id": "VARCHAR", "cnpj": "VARCHAR", "razao_social": "VARCHAR", "segmento": "VARCHAR",
             "uf": "VARCHAR",
             "rating_credito": "VARCHAR", "limite_credito": "DECIMAL(18,2)", "prazo_padrao_dias": "INTEGER",
             "data_cadastro": "DATE"},
            saida / "cobranca" / "clientes.parquet", tmp_path)

        contagens["cobranca/faturas"] = gravar_parquet(
            con, linhas_faturas,
            {"fatura_id": "VARCHAR", "cliente_id": "VARCHAR", "unidade_negocio_id": "VARCHAR",
             "centro_custo_id": "VARCHAR", "data_emissao": "DATE", "data_vencimento": "DATE",
             "valor_bruto": "DECIMAL(18,2)", "moeda": "VARCHAR", "_extraido_em": "TIMESTAMP"},
            saida / "cobranca" / "faturas.parquet", tmp_path)

        contagens["cobranca/recebimentos"] = gravar_parquet(
            con,
            [(r["recebimento_id"], r["fatura_id"], r["data_recebimento"].isoformat(), r["valor_recebido"],
              r["tipo_recebimento"], r["meio_pagamento"]) for r in recebimentos],
            {"recebimento_id": "VARCHAR", "fatura_id": "VARCHAR", "data_recebimento": "DATE",
             "valor_recebido": "DECIMAL(18,2)", "tipo_recebimento": "VARCHAR", "meio_pagamento": "VARCHAR"},
            saida / "cobranca" / "recebimentos.parquet", tmp_path)

        contagens["planejamento/versoes"] = gravar_parquet(
            con, versoes,
            {"versao_id": "VARCHAR", "cenario": "VARCHAR", "ano_fiscal": "INTEGER", "mes_corte": "INTEGER",
             "descricao": "VARCHAR", "status": "VARCHAR", "data_aprovacao": "DATE", "aprovado_por": "VARCHAR"},
            saida / "planejamento" / "versoes.parquet", tmp_path)

        contagens["planejamento/valores"] = gravar_parquet(
            con, valores_plano,
            {"versao_id": "VARCHAR", "mes_referencia": "DATE", "conta_codigo": "VARCHAR",
             "centro_custo_id": "VARCHAR", "valor": "DECIMAL(18,2)", "_exportado_em": "TIMESTAMP"},
            saida / "planejamento" / "valores.parquet", tmp_path)

        contagens["mercado/cambio"] = gravar_parquet(
            con, cambio.linhas,
            {"data_cotacao": "DATE", "moeda": "VARCHAR", "taxa_compra": "DECIMAL(10,4)",
             "taxa_venda": "DECIMAL(10,4)"},
            saida / "mercado" / "cambio.parquet", tmp_path)

    (saida / "_cenario.json").write_text(json.dumps(cenario, indent=2, ensure_ascii=False), encoding="utf-8")
    manifesto = {
        "gerado_em": datetime.now().isoformat(timespec="seconds"),
        "semente": args.semente,
        "data_inicio": DATA_INICIO.isoformat(),
        "data_corte": args.data_corte.isoformat(),
        "cenario_origem": cenario["origem"],
        "cenario_empresa": cenario["empresa"],
        "cenario_narrativa": cenario["narrativa"],
        "ajustes_validacao": ajustes,
        "linhas_por_arquivo": contagens,
    }
    (saida / "_manifesto.json").write_text(json.dumps(manifesto, indent=2, ensure_ascii=False), encoding="utf-8")
    for nome, quantidade in contagens.items():
        print(f"[gerador] {nome:<26} {quantidade:>8} linhas")
    print(f"[gerador] cenario salvo em {saida / '_cenario.json'}")
    print("[gerador] concluido.")


if __name__ == "__main__":
    main()

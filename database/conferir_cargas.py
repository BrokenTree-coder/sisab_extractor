"""Conferencia das cargas no banco SOFIA (verificacoes K1 a K5).

STATUS: Versao final (Semana 2) para conferencia das cargas no servidor SOFIA.

O que este script verifica:
  K1. Cargas fechadas    -> status em controle.carga (nenhuma iniciada/falhou sem explicacao)
  K2. Linhas preservadas -> linhas_origem x linhas_carregadas por carga (+ conferencia na bronze)
  K3. Contagem x ETL     -> contagem no banco por fonte/recorte x manifesto de cada ETL:
                            * SINASC / SIM : por fonte e ano
                            * SINAN        : por agravo e ano
                            * IBGE/SIDRA   : por tabela e ano
                            * SISAB        : por tema (alinhado ao relatorio_e2_silver.json)
                            * SISPRENATAL  : por arquivo (bronze.sisprenatal_raw)
  K4. Chave territorial  -> % de linhas com municipio existente em silver.municipio + excecoes
  K5. Senha fora do git  -> git grep -i por credencial atribuida no repositorio (so vazia passa)

Decisao de formato (.py em vez de .sql puro):
  Escolhido script unico em Python porque K3 precisa ler manifestos JSON/CSV
  do disco para comparar automaticamente com o banco, K5 executa git grep no
  repositorio, e a checagem dinamica em information_schema evita falhas
  enquanto tabelas de outras fontes ainda estiverem sendo criadas.

Conexao com PostgreSQL:
  Prioridade: --dsn -> SOFIA_DB_URL / DATABASE_URL (util com tunel) ->
  variaveis libpq (PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD) ->
  variaveis do projeto (SOFIA_DB_HOST, SOFIA_DB_PORT, SOFIA_DB_NAME,
  SOFIA_DB_USER, SOFIA_DB_PASSWORD). Nunca gravar credenciais no Git.
  Suporta automaticamente psycopg (v3) ou psycopg2.

Exemplos de uso:
  # Visualizar o plano completo de K1..K5 e o contrato esperado de cada fonte (sem banco)
  python database/conferir_cargas.py --plano

  # Rodar apenas K5 (verificacao de senhas no repositorio Git, sem banco)
  python database/conferir_cargas.py --somente-k5

  # Rodar todas as verificacoes (K1..K5) contra o servidor PostgreSQL
  python database/conferir_cargas.py \\
      --manifesto SISAB=data/silver/relatorio_e2_silver.json \\
      --manifesto SINAN=pipeline_sofia/sinan/relatorios/etl_sinan/carga/manifesto_k3_sinan.csv \\
      --saida-json conferencia_cargas.json \\
      --saida-md conferencia_cargas.md
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Montado por concatenacao para evitar falso positivo do proprio script em K5.
PADRAO_SENHA_K5 = "PASSWORD" + "="
RE_VALOR_SENHA = re.compile(r"password\s*=\s*(.*)$", re.IGNORECASE)
RE_TOKEN_SENHA = re.compile(r'password\s*=\s*("[^"]*"|\'[^\']*\'|\S*)', re.IGNORECASE)
RE_REF_VAR_AMBIENTE = re.compile(
    r"^(?:\$\{?[A-Za-z_][A-Za-z0-9_]*\}?|\$env:[A-Za-z_][A-Za-z0-9_]*|%[A-Za-z_][A-Za-z0-9_]*%)$"
)

BASE_DIR = Path(__file__).resolve().parent.parent


# =====================================================================
# CONFIGURACAO DECLARATIVA POR FONTE (ALINHAR COM O TIME ATE 17/12)
# =====================================================================

# Mapeamento fonte (controle.carga.fonte) -> tabela bronze correspondente (K2).
# PENDENTE: confirmar nome final da tabela bronze do IBGE (Luisa).
# SINAN: tabela unica bronze.sinan_raw para todos os agravos (confirmado pelo Edson).
TABELAS_BRONZE_POR_FONTE: dict[str, tuple[str, str]] = {
    "SINASC": ("bronze", "sinasc_raw"),
    "SIM": ("bronze", "sim_raw"),
    "SISAB": ("bronze", "sisab_raw"),
    "SISPRENATAL": ("bronze", "sisprenatal_raw"),
    "SINAN": ("bronze", "sinan_raw"),
    # "IBGE":  ("bronze", "ibge_raw"),        # PENDENTE (Luisa): usa controle.carga / bronze?
}


@dataclass(frozen=True)
class AlvoK3:
    """Define como extrair a contagem no banco para comparar com o manifesto do ETL (K3)."""

    fonte: str
    responsavel: str
    recorte: str
    schema: str
    tabela: str
    sql_contagem: str
    pendente_alinhamento: str | None = None


# Cada query retorna colunas (chave TEXT, linhas BIGINT) para comparar 1:1 com o manifesto.
ALVOS_K3: list[AlvoK3] = [
    AlvoK3(
        fonte="SINASC",
        responsavel="Leticia",
        recorte="ano",
        schema="silver",
        tabela="nascimento",
        sql_contagem="""
            SELECT COALESCE(ano_nascimento::text, 'SEM_ANO') AS chave,
                   COUNT(*)::bigint AS linhas
            FROM silver.nascimento
            GROUP BY 1
            ORDER BY 1
        """,
        pendente_alinhamento="Confirmar caminho e formato do manifesto do ETL SINASC",
    ),
    AlvoK3(
        fonte="SIM",
        responsavel="Leticia",
        recorte="ano",
        schema="silver",
        tabela="obito",
        sql_contagem="""
            SELECT COALESCE(ano_obito::text, 'SEM_ANO') AS chave,
                   COUNT(*)::bigint AS linhas
            FROM silver.obito
            GROUP BY 1
            ORDER BY 1
        """,
        pendente_alinhamento="Confirmar caminho e formato do manifesto do ETL SIM",
    ),
    AlvoK3(
        fonte="SINAN",
        responsavel="Edson",
        recorte="agravo + ano",
        schema="silver",
        tabela="notificacao",
        sql_contagem="""
            SELECT agravo::text || ':' || COALESCE(ano_arquivo::text, 'SEM_ANO') AS chave,
                   COUNT(*)::bigint AS linhas
            FROM silver.notificacao
            GROUP BY 1
            ORDER BY 1
        """,
        pendente_alinhamento=(
            "Manifesto: relatorios/etl_sinan/carga/manifesto_k3_sinan.csv (agravo,ano,linhas), "
            "gravado pelo pipeline_sofia/sinan/etl/e6_carregar.py"
        ),
    ),
    AlvoK3(
        fonte="IBGE",
        responsavel="Luisa",
        recorte="tabela + ano",
        schema="silver",
        tabela="ibge_valor",
        sql_contagem="""
            SELECT tabela::text || ':' || COALESCE(ano::text, 'SEM_ANO') AS chave,
                   COUNT(*)::bigint AS linhas
            FROM silver.ibge_valor
            GROUP BY 1
            ORDER BY 1
        """,
        pendente_alinhamento=(
            "PENDENTE (Luisa): confirmar schema/nome final da tabela (ibge_valor ou ibge_indicador?), "
            "colunas de tabela/ano e formato do manifesto do ETL IBGE"
        ),
    ),
    AlvoK3(
        fonte="SISAB",
        responsavel="Jean / Leticia",
        recorte="tema",
        schema="silver",
        tabela="sisab_valor",
        sql_contagem="""
            SELECT tema::text AS chave,
                   COUNT(*)::bigint AS linhas
            FROM silver.sisab_valor
            GROUP BY 1
            ORDER BY 1
        """,
        pendente_alinhamento=None,
    ),
    AlvoK3(
        fonte="SISPRENATAL",
        responsavel="Jean",
        recorte="arquivo",
        schema="bronze",
        tabela="sisprenatal_raw",
        sql_contagem="""
            SELECT c.arquivo::text AS chave,
                   COUNT(*)::bigint AS linhas
            FROM bronze.sisprenatal_raw r
            JOIN controle.carga c ON c.id_carga = r.id_carga
            GROUP BY 1
            ORDER BY 1
        """,
        pendente_alinhamento=(
            "Nesta semana confere na bronze por arquivo; em janeiro estender para a silver"
        ),
    ),
]


@dataclass(frozen=True)
class AlvoK4:
    """Define uma coluna/expressao de municipio (6 digitos) a validar contra silver.municipio."""

    nome: str
    responsavel: str
    schema: str
    tabela: str
    expr_municipio: str
    observacao: str = ""
    coluna_status: str | None = None
    valor_status_valido: str = "valido"
    expr_codigo_bruto: str | None = None


ALVOS_K4: list[AlvoK4] = [
    AlvoK4(
        nome="silver.nascimento (cod_municipio_residencia)",
        responsavel="Leticia",
        schema="silver",
        tabela="nascimento",
        expr_municipio="cod_municipio_residencia",
        observacao="Municipio de residencia da mae",
    ),
    AlvoK4(
        nome="silver.nascimento (cod_municipio_nascimento)",
        responsavel="Leticia",
        schema="silver",
        tabela="nascimento",
        expr_municipio="cod_municipio_nascimento",
        observacao="Municipio de ocorrencia do nascimento",
    ),
    AlvoK4(
        nome="silver.obito (cod_municipio_residencia)",
        responsavel="Leticia",
        schema="silver",
        tabela="obito",
        expr_municipio="cod_municipio_residencia",
        observacao="Municipio de residencia no obito",
    ),
    AlvoK4(
        nome="silver.obito (cod_municipio_ocorrencia)",
        responsavel="Leticia",
        schema="silver",
        tabela="obito",
        expr_municipio="cod_municipio_ocorrencia",
        observacao="Municipio de ocorrencia do obito",
    ),
    AlvoK4(
        nome="silver.sisab_valor (cod_municipio)",
        responsavel="Jean / Leticia",
        schema="silver",
        tabela="sisab_valor",
        expr_municipio="cod_municipio",
        observacao="Municipio IBGE 6 digitos do SISAB",
    ),
    AlvoK4(
        nome="bronze.sisprenatal_raw (CO_MUN_UBS via JSONB)",
        responsavel="Jean",
        schema="bronze",
        tabela="sisprenatal_raw",
        expr_municipio="NULLIF(LEFT(TRIM(registro->>'CO_MUN_UBS'), 6), '')",
        observacao="Municipio da UBS (NAO residencia); checa antes da silver (pega 4 municipios novos)",
    ),
    AlvoK4(
        nome="silver.sisprenatal_atendimento_mes (cod_municipio_ubs)",
        responsavel="Jean",
        schema="silver",
        tabela="sisprenatal_atendimento_mes",
        expr_municipio="cod_municipio_ubs",
        observacao="Proposta para janeiro; ignorado automaticamente enquanto a tabela nao existir",
    ),
    AlvoK4(
        nome="silver.notificacao (mun_res)",
        responsavel="Edson",
        schema="silver",
        tabela="notificacao",
        expr_municipio="mun_res",
        observacao=(
            "Municipio de residencia; mun_res tem FK para silver.municipio (codigo invalido entra "
            "nulo com motivo em status_mun_res e valor original em id_mn_resi)"
        ),
        coluna_status="status_mun_res",
        valor_status_valido="valido",
        expr_codigo_bruto="NULLIF(TRIM(id_mn_resi), '')",
    ),
    AlvoK4(
        nome="silver.notificacao (mun_not)",
        responsavel="Edson",
        schema="silver",
        tabela="notificacao",
        expr_municipio="mun_not",
        observacao=(
            "Municipio de notificacao; mun_not tem FK para silver.municipio (codigo invalido entra "
            "nulo com motivo em status_mun_not e valor original em id_municip)"
        ),
        coluna_status="status_mun_not",
        valor_status_valido="valido",
        expr_codigo_bruto="NULLIF(TRIM(id_municip), '')",
    ),
    AlvoK4(
        nome="silver.ibge_valor (cod_municipio)",
        responsavel="Luisa",
        schema="silver",
        tabela="ibge_valor",
        expr_municipio="cod_municipio",
        observacao="PENDENTE (Luisa): confirmar nome exato da tabela e coluna de municipio (6 digitos)",
    ),
]


# =====================================================================
# UTILITARIOS DE CONEXAO E SCHEMA
# =====================================================================


MAPA_ENV_CONEXAO: tuple[tuple[str, str, str], ...] = (
    ("PGHOST", "SOFIA_DB_HOST", "host"),
    ("PGPORT", "SOFIA_DB_PORT", "port"),
    ("PGDATABASE", "SOFIA_DB_NAME", "dbname"),
    ("PGUSER", "SOFIA_DB_USER", "user"),
    ("PGPASSWORD", "SOFIA_DB_PASSWORD", "password"),
)


def _resolver_dsn(dsn: str | None = None, env: Mapping[str, str] | None = None) -> str | None:
    """Resolve URL/DSN PostgreSQL via --dsn, SOFIA_DB_URL ou DATABASE_URL."""
    origem = os.environ if env is None else env
    candidato = (dsn or "").strip()
    if not candidato:
        candidato = (origem.get("SOFIA_DB_URL") or origem.get("DATABASE_URL") or "").strip()
    return candidato or None


def _resolver_parametros_conexao(env: Mapping[str, str] | None = None) -> dict[str, Any]:
    """Resolve parametros de conexao priorizando PG* com fallback para SOFIA_DB_*."""
    origem = os.environ if env is None else env
    kwargs: dict[str, Any] = {}
    for var_pg, var_sofia, param in MAPA_ENV_CONEXAO:
        val = origem.get(var_pg)
        if not val:
            val = origem.get(var_sofia)
        if val:
            kwargs[param] = val
    return kwargs


def conectar_postgres(dsn: str | None = None) -> Any:
    """Abre conexao com PostgreSQL usando psycopg (v3) ou psycopg2 (URL, PG* ou SOFIA_DB_*)."""
    driver_erro: list[str] = []
    dsn_efetivo = _resolver_dsn(dsn)
    kwargs = {} if dsn_efetivo else _resolver_parametros_conexao()

    try:
        import psycopg  # type: ignore[import-not-found]

        return psycopg.connect(dsn_efetivo) if dsn_efetivo else psycopg.connect(**kwargs)
    except ImportError as exc:
        driver_erro.append(f"psycopg: {exc}")

    try:
        import psycopg2  # type: ignore[import-not-found]

        return psycopg2.connect(dsn_efetivo) if dsn_efetivo else psycopg2.connect(**kwargs)
    except ImportError as exc:
        driver_erro.append(f"psycopg2: {exc}")

    raise RuntimeError(
        "Nenhum driver PostgreSQL instalado (instale 'psycopg[binary]' ou 'psycopg2-binary'). "
        f"Detalhes: {'; '.join(driver_erro)}"
    )


def tabela_existe(conn: Any, schema: str, tabela: str) -> bool:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = %s
              AND table_name   = %s
            LIMIT 1
            """,
            (schema, tabela),
        )
        return cur.fetchone() is not None


def executar_consulta_dict(conn: Any, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        colunas = [desc[0] for desc in cur.description]
        return [dict(zip(colunas, row)) for row in cur.fetchall()]


# =====================================================================
# K1. CARGAS FECHADAS
# =====================================================================


def verificar_k1_cargas_fechadas(conn: Any) -> dict[str, Any]:
    """K1: verifica status das cargas em controle.carga."""
    criterio = "nenhuma 'iniciada' nem 'falhou' sem explicacao (observacao)"
    if not tabela_existe(conn, "controle", "carga"):
        return {
            "codigo": "K1",
            "nome": "Cargas fechadas",
            "status": "pendente",
            "criterio": criterio,
            "resumo": "Tabela controle.carga ainda nao existe no banco.",
            "detalhes": {},
        }

    # Consulta oficial especificada no card
    resumo_status = executar_consulta_dict(
        conn,
        """
        SELECT fonte, status, COUNT(*)::bigint AS qtd
        FROM controle.carga
        GROUP BY 1, 2
        ORDER BY 1, 2
        """,
    )

    abertas_ou_falhas = executar_consulta_dict(
        conn,
        """
        SELECT id_carga,
               fonte,
               ano,
               uf,
               arquivo,
               status,
               iniciada_em::text AS iniciada_em,
               observacao
        FROM controle.carga
        WHERE status IN ('iniciada', 'falhou')
        ORDER BY fonte, id_carga
        """,
    )

    sem_explicacao = [
        item for item in abertas_ou_falhas if not (item.get("observacao") or "").strip()
    ]
    com_explicacao = [
        item for item in abertas_ou_falhas if (item.get("observacao") or "").strip()
    ]

    if not resumo_status:
        status = "atencao"
        resumo = "Nenhuma carga registrada em controle.carga ate o momento."
    elif sem_explicacao:
        status = "reprovado"
        resumo = (
            f"{len(sem_explicacao)} carga(s) em 'iniciada'/'falhou' SEM observacao explicativa "
            f"(e {len(com_explicacao)} com observacao)."
        )
    elif com_explicacao:
        status = "atencao"
        resumo = (
            f"0 cargas sem explicacao; {len(com_explicacao)} carga(s) em 'iniciada'/'falhou' "
            "com observacao registrada para revisao."
        )
    else:
        status = "aprovado"
        total_cargas = sum(int(r["qtd"]) for r in resumo_status)
        resumo = f"Todas as {total_cargas} cargas registradas estao com status 'concluida'."

    return {
        "codigo": "K1",
        "nome": "Cargas fechadas",
        "status": status,
        "criterio": criterio,
        "resumo": resumo,
        "detalhes": {
            "por_fonte_status": resumo_status,
            "sem_explicacao": sem_explicacao,
            "com_explicacao": com_explicacao,
        },
    }


# =====================================================================
# K2. LINHAS PRESERVADAS
# =====================================================================


def verificar_k2_linhas_preservadas(conn: Any) -> dict[str, Any]:
    """K2: compara linhas_origem x linhas_carregadas por carga e confere contagem real na bronze."""
    criterio = "linhas_origem == linhas_carregadas (ou diferenca explicada em observacao)"
    if not tabela_existe(conn, "controle", "carga"):
        return {
            "codigo": "K2",
            "nome": "Linhas preservadas",
            "status": "pendente",
            "criterio": criterio,
            "resumo": "Tabela controle.carga ainda nao existe no banco.",
            "detalhes": {},
        }

    divergencias_controle = executar_consulta_dict(
        conn,
        """
        SELECT id_carga,
               fonte,
               ano,
               uf,
               arquivo,
               status,
               linhas_origem,
               linhas_carregadas,
               (linhas_carregadas - linhas_origem) AS diferenca,
               observacao
        FROM controle.carga
        WHERE linhas_origem IS NULL
           OR linhas_carregadas IS NULL
           OR linhas_origem <> linhas_carregadas
        ORDER BY fonte, id_carga
        """,
    )

    sem_explicacao = [
        item for item in divergencias_controle if not (item.get("observacao") or "").strip()
    ]
    com_explicacao = [
        item for item in divergencias_controle if (item.get("observacao") or "").strip()
    ]

    # Cheque duplo: compara controle.carga.linhas_carregadas com COUNT(*) real na bronze.*_raw
    divergencias_bronze: list[dict[str, Any]] = []
    bronzes_verificadas: list[str] = []
    bronzes_ausentes: list[str] = []

    for fonte, (schema, tabela) in TABELAS_BRONZE_POR_FONTE.items():
        if not tabela_existe(conn, schema, tabela):
            bronzes_ausentes.append(f"{schema}.{tabela}")
            continue
        bronzes_verificadas.append(f"{schema}.{tabela}")
        rows = executar_consulta_dict(
            conn,
            f"""
            SELECT c.id_carga,
                   c.fonte,
                   c.arquivo,
                   c.linhas_carregadas,
                   COUNT(b.id_bronze)::bigint AS linhas_na_bronze
            FROM controle.carga c
            LEFT JOIN {schema}.{tabela} b ON b.id_carga = c.id_carga
            WHERE c.fonte = %s
              AND c.status = 'concluida'
            GROUP BY c.id_carga, c.fonte, c.arquivo, c.linhas_carregadas
            HAVING COALESCE(c.linhas_carregadas, -1) <> COUNT(b.id_bronze)
            ORDER BY c.id_carga
            """,
            (fonte,),
        )
        divergencias_bronze.extend(rows)

    if sem_explicacao or divergencias_bronze:
        status = "reprovado"
        resumo = (
            f"{len(sem_explicacao)} divergencia(s) linhas_origem x linhas_carregadas sem explicacao; "
            f"{len(divergencias_bronze)} divergencia(s) entre controle.carga e COUNT(*) na bronze."
        )
    elif com_explicacao:
        status = "atencao"
        resumo = (
            f"0 divergencias sem explicacao; {len(com_explicacao)} diferenca(s) documentada(s) "
            f"em observacao. Bronzes conferidas: {len(bronzes_verificadas)}."
        )
    else:
        status = "aprovado"
        resumo = (
            "Todas as cargas preservam linhas_origem == linhas_carregadas e batem com a bronze "
            f"({len(bronzes_verificadas)} tabela(s) bronze verificada(s))."
        )

    return {
        "codigo": "K2",
        "nome": "Linhas preservadas",
        "status": status,
        "criterio": criterio,
        "resumo": resumo,
        "detalhes": {
            "divergencias_sem_explicacao": sem_explicacao,
            "divergencias_com_explicacao": com_explicacao,
            "divergencias_controle_vs_bronze": divergencias_bronze,
            "bronzes_verificadas": bronzes_verificadas,
            "bronzes_ausentes": bronzes_ausentes,
        },
    }


# =====================================================================
# K3. CONTAGEM NO BANCO x MANIFESTO DO ETL
# =====================================================================


def carregar_contagens_manifesto(fonte: str, caminho: Path) -> dict[str, int]:
    """Le contagens esperadas de um manifesto de ETL (JSON ou CSV).

    Formatos suportados:
      1. Formato nativo do SISAB (data/silver/relatorio_e2_silver.json):
         {"temas": [{"tema": "sifg", "linhas_silver": 32654, ...}, ...]}
      2. Contrato padrao JSON (para qualquer fonte):
         - {"contagens": {"<chave>": <linhas>, ...}}
         - ou lista: [{"chave": "<chave>", "linhas": <linhas>}, ...]
           (tambem aceita campos especificos: agravo/tabela/tema/arquivo + ano opcional)
      3. Contrato padrao CSV:
         - colunas: chave,linhas (ou agravo/tabela/tema/arquivo + ano opcional + linhas)
    """
    if not caminho.exists():
        raise FileNotFoundError(f"Manifesto nao encontrado para {fonte}: {caminho}")

    if caminho.suffix.lower() == ".csv":
        resultado: dict[str, int] = {}
        with caminho.open("r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                chave = _extrair_chave_registro_manifesto(row)
                linhas = int(row.get("linhas") or row.get("linhas_silver") or row.get("n_linhas") or 0)
                resultado[chave] = resultado.get(chave, 0) + linhas
        return resultado

    dados = json.loads(caminho.read_text(encoding="utf-8"))

    # Caso 1: relatorio_e2_silver.json do SISAB
    if isinstance(dados, dict) and "temas" in dados and isinstance(dados["temas"], list):
        return {
            str(item["tema"]): int(item["linhas_silver"])
            for item in dados["temas"]
            if "tema" in item and "linhas_silver" in item
        }

    # Caso 2a: {"contagens": {"chave": n, ...}}
    if isinstance(dados, dict) and isinstance(dados.get("contagens"), dict):
        return {str(k): int(v) for k, v in dados["contagens"].items()}

    # Caso 2b: lista de objetos [{"chave": ..., "linhas": ...}, ...]
    itens = dados if isinstance(dados, list) else dados.get("itens", [])
    if isinstance(itens, list) and itens:
        resultado = {}
        for item in itens:
            chave = _extrair_chave_registro_manifesto(item)
            linhas = int(item.get("linhas") or item.get("linhas_silver") or item.get("n_linhas") or 0)
            resultado[chave] = resultado.get(chave, 0) + linhas
        return resultado

    raise ValueError(
        f"Formato de manifesto nao reconhecido em {caminho}. "
        "Use {'contagens': {'chave': n}} ou CSV com colunas 'chave,linhas'."
    )


def _extrair_chave_registro_manifesto(reg: dict[str, Any]) -> str:
    if reg.get("chave") is not None and str(reg["chave"]).strip():
        return str(reg["chave"]).strip()
    for campo_dim in ("agravo", "tabela", "tema", "arquivo"):
        val = reg.get(campo_dim)
        if val is not None and str(val).strip():
            ano = reg.get("ano")
            if ano is not None and str(ano).strip() and campo_dim in ("agravo", "tabela"):
                return f"{str(val).strip()}:{str(ano).strip()}"
            return str(val).strip()
    if reg.get("ano") is not None and str(reg["ano"]).strip():
        return str(reg["ano"]).strip()
    raise ValueError(f"Registro de manifesto sem coluna de chave reconhecivel: {reg!r}")


def verificar_k3_contagem_vs_etl(
    conn: Any,
    manifestos: dict[str, Path],
) -> dict[str, Any]:
    """K3: compara contagem no banco por fonte/recorte com o manifesto do ETL."""
    criterio = "contagens no banco == contagens no manifesto do ETL (por fonte/recorte)"
    resultados_por_fonte: list[dict[str, Any]] = []
    houve_divergencia = False
    houve_pendencia = False

    for alvo in ALVOS_K3:
        existe_tab = tabela_existe(conn, alvo.schema, alvo.tabela)
        if not existe_tab:
            houve_pendencia = True
            resultados_por_fonte.append(
                {
                    "fonte": alvo.fonte,
                    "responsavel": alvo.responsavel,
                    "recorte": alvo.recorte,
                    "tabela": f"{alvo.schema}.{alvo.tabela}",
                    "status": "pendente",
                    "motivo": f"Tabela {alvo.schema}.{alvo.tabela} ainda nao existe no banco.",
                    "pendente_alinhamento": alvo.pendente_alinhamento,
                }
            )
            continue

        try:
            linhas_banco = executar_consulta_dict(conn, alvo.sql_contagem)
        except Exception as exc:  # noqa: BLE001 - rascunho degrada graciosamente se coluna divergir
            houve_pendencia = True
            resultados_por_fonte.append(
                {
                    "fonte": alvo.fonte,
                    "responsavel": alvo.responsavel,
                    "recorte": alvo.recorte,
                    "tabela": f"{alvo.schema}.{alvo.tabela}",
                    "status": "pendente",
                    "motivo": f"Consulta precisa de ajuste de colunas/schema: {exc}",
                    "pendente_alinhamento": alvo.pendente_alinhamento,
                }
            )
            continue

        contagem_banco = {str(r["chave"]): int(r["linhas"]) for r in linhas_banco}
        caminho_manifesto = manifestos.get(alvo.fonte.upper())

        if caminho_manifesto is None:
            houve_pendencia = True
            resultados_por_fonte.append(
                {
                    "fonte": alvo.fonte,
                    "responsavel": alvo.responsavel,
                    "recorte": alvo.recorte,
                    "tabela": f"{alvo.schema}.{alvo.tabela}",
                    "status": "pendente",
                    "motivo": (
                        "Manifesto do ETL nao informado (passe --manifesto "
                        f"{alvo.fonte}=<caminho>)."
                    ),
                    "total_linhas_banco": sum(contagem_banco.values()),
                    "chaves_no_banco": len(contagem_banco),
                    "pendente_alinhamento": alvo.pendente_alinhamento,
                }
            )
            continue

        contagem_etl = carregar_contagens_manifesto(alvo.fonte, caminho_manifesto)
        todas_chaves = sorted(set(contagem_banco) | set(contagem_etl))
        divergencias = []
        for chave in todas_chaves:
            n_banco = contagem_banco.get(chave, 0)
            n_etl = contagem_etl.get(chave, 0)
            if n_banco != n_etl:
                divergencias.append(
                    {
                        "chave": chave,
                        "banco": n_banco,
                        "etl": n_etl,
                        "diferenca": n_banco - n_etl,
                    }
                )

        if divergencias:
            houve_divergencia = True
            status_fonte = "reprovado"
        else:
            status_fonte = "aprovado"

        resultados_por_fonte.append(
            {
                "fonte": alvo.fonte,
                "responsavel": alvo.responsavel,
                "recorte": alvo.recorte,
                "tabela": f"{alvo.schema}.{alvo.tabela}",
                "manifesto": str(caminho_manifesto),
                "status": status_fonte,
                "chaves_comparadas": len(todas_chaves),
                "total_linhas_banco": sum(contagem_banco.values()),
                "total_linhas_etl": sum(contagem_etl.values()),
                "divergencias": divergencias,
            }
        )

    if houve_divergencia:
        status_geral = "reprovado"
        resumo = "Ha divergencia de contagem entre o banco e o manifesto do ETL em ao menos uma fonte."
    elif houve_pendencia:
        status_geral = "pendente"
        n_ok = sum(1 for r in resultados_por_fonte if r["status"] == "aprovado")
        resumo = (
            f"{n_ok}/{len(resultados_por_fonte)} fonte(s) conciliadas; "
            "demais pendentes de tabela ou manifesto."
        )
    else:
        status_geral = "aprovado"
        resumo = f"Todas as {len(resultados_por_fonte)} fontes batem 100% com seus manifestos de ETL."

    return {
        "codigo": "K3",
        "nome": "Contagem x ETL",
        "status": status_geral,
        "criterio": criterio,
        "resumo": resumo,
        "detalhes": {"fontes": resultados_por_fonte},
    }


# =====================================================================
# K4. CHAVE TERRITORIAL
# =====================================================================


def verificar_k4_chave_territorial(conn: Any, limite_excecoes: int = 50) -> dict[str, Any]:
    """K4: calcula % de linhas com municipio valido em silver.municipio e lista excecoes."""
    criterio = "100% dos municipios preenchidos existentes em silver.municipio, ou lista das excecoes"
    if not tabela_existe(conn, "silver", "municipio"):
        return {
            "codigo": "K4",
            "nome": "Chave territorial",
            "status": "pendente",
            "criterio": criterio,
            "resumo": "Tabela de referencia silver.municipio ainda nao existe no banco.",
            "detalhes": {},
        }

    resultados: list[dict[str, Any]] = []
    houve_invalidos = False
    houve_nulos = False

    for alvo in ALVOS_K4:
        if not tabela_existe(conn, alvo.schema, alvo.tabela):
            resultados.append(
                {
                    "alvo": alvo.nome,
                    "responsavel": alvo.responsavel,
                    "status": "pendente",
                    "motivo": f"Tabela {alvo.schema}.{alvo.tabela} ainda nao existe no banco.",
                    "observacao": alvo.observacao,
                }
            )
            continue

        try:
            resumo_row = executar_consulta_dict(
                conn,
                f"""
                WITH base AS (
                    SELECT ({alvo.expr_municipio})::text AS cod_mun
                    FROM {alvo.schema}.{alvo.tabela}
                )
                SELECT COUNT(*)::bigint AS total_linhas,
                       COUNT(b.cod_mun)::bigint AS linhas_com_municipio,
                       COUNT(*) FILTER (WHERE b.cod_mun IS NULL)::bigint AS linhas_nulas,
                       COUNT(m.cod_municipio)::bigint AS linhas_validas,
                       COUNT(*) FILTER (
                           WHERE b.cod_mun IS NOT NULL AND m.cod_municipio IS NULL
                       )::bigint AS linhas_invalidas
                FROM base b
                LEFT JOIN silver.municipio m ON m.cod_municipio = b.cod_mun
                """,
            )[0]

            excecoes = executar_consulta_dict(
                conn,
                f"""
                WITH base AS (
                    SELECT ({alvo.expr_municipio})::text AS cod_mun
                    FROM {alvo.schema}.{alvo.tabela}
                )
                SELECT b.cod_mun AS cod_municipio_invalido,
                       COUNT(*)::bigint AS qtd_linhas
                FROM base b
                LEFT JOIN silver.municipio m ON m.cod_municipio = b.cod_mun
                WHERE b.cod_mun IS NOT NULL
                  AND m.cod_municipio IS NULL
                GROUP BY 1
                ORDER BY qtd_linhas DESC, cod_municipio_invalido
                LIMIT %s
                """,
                (limite_excecoes,),
            )

            distribuicao_status: list[dict[str, Any]] | None = None
            excecoes_status: list[dict[str, Any]] | None = None
            if alvo.coluna_status:
                distribuicao_status = executar_consulta_dict(
                    conn,
                    f"""
                    SELECT COALESCE({alvo.coluna_status}::text, 'SEM_STATUS') AS status,
                           COUNT(*)::bigint AS qtd_linhas
                    FROM {alvo.schema}.{alvo.tabela}
                    GROUP BY 1
                    ORDER BY qtd_linhas DESC, status
                    """,
                )
                if alvo.expr_codigo_bruto:
                    excecoes_status = executar_consulta_dict(
                        conn,
                        f"""
                        WITH base AS (
                            SELECT COALESCE({alvo.coluna_status}::text, 'SEM_STATUS') AS status,
                                   ({alvo.expr_codigo_bruto})::text AS cod_bruto
                            FROM {alvo.schema}.{alvo.tabela}
                            WHERE COALESCE({alvo.coluna_status}::text, '') <> %s
                        )
                        SELECT status,
                               cod_bruto AS cod_municipio_original,
                               COUNT(*)::bigint AS qtd_linhas
                        FROM base
                        WHERE cod_bruto IS NOT NULL
                        GROUP BY 1, 2
                        ORDER BY qtd_linhas DESC, status, cod_municipio_original
                        LIMIT %s
                        """,
                        (alvo.valor_status_valido, limite_excecoes),
                    )
        except Exception as exc:  # noqa: BLE001
            resultados.append(
                {
                    "alvo": alvo.nome,
                    "responsavel": alvo.responsavel,
                    "status": "pendente",
                    "motivo": f"Expressao precisa de ajuste de coluna: {exc}",
                    "observacao": alvo.observacao,
                }
            )
            continue

        total = int(resumo_row["total_linhas"])
        preenchidos = int(resumo_row["linhas_com_municipio"])
        validos = int(resumo_row["linhas_validas"])
        invalidos = int(resumo_row["linhas_invalidas"])
        nulos = int(resumo_row["linhas_nulas"])

        pct_preenchidos = round(100.0 * validos / preenchidos, 4) if preenchidos > 0 else 100.0
        pct_total = round(100.0 * validos / total, 4) if total > 0 else 100.0

        if invalidos > 0:
            houve_invalidos = True
            status_alvo = "reprovado"
        elif nulos > 0:
            houve_nulos = True
            status_alvo = "atencao"
        else:
            status_alvo = "aprovado"

        item_resultado: dict[str, Any] = {
            "alvo": alvo.nome,
            "responsavel": alvo.responsavel,
            "status": status_alvo,
            "total_linhas": total,
            "linhas_com_municipio": preenchidos,
            "linhas_validas": validos,
            "linhas_nulas": nulos,
            "linhas_invalidas": invalidos,
            "pct_valido_sobre_preenchidos": pct_preenchidos,
            "pct_valido_sobre_total": pct_total,
            "excecoes": excecoes,
            "observacao": alvo.observacao,
        }
        if alvo.coluna_status and distribuicao_status is not None:
            item_resultado["coluna_status"] = alvo.coluna_status
            item_resultado["linhas_status_nao_valido"] = sum(
                int(r["qtd_linhas"])
                for r in distribuicao_status
                if r["status"] != alvo.valor_status_valido
            )
            item_resultado["distribuicao_status"] = distribuicao_status
            if excecoes_status is not None:
                item_resultado["excecoes_status"] = excecoes_status

        resultados.append(item_resultado)

    avaliados = [r for r in resultados if r["status"] != "pendente"]
    if houve_invalidos:
        status_geral = "reprovado"
        resumo = "Encontrados codigos de municipio ausentes de silver.municipio (ver lista de excecoes)."
    elif not avaliados:
        status_geral = "pendente"
        resumo = "Nenhuma tabela alvo de K4 encontrada no banco ainda."
    elif houve_nulos:
        status_geral = "atencao"
        resumo = (
            f"100% dos codigos preenchidos existem em silver.municipio ({len(avaliados)} alvo(s)), "
            "com linhas nulas reportadas para revisao."
        )
    else:
        status_geral = "aprovado"
        resumo = f"100% de cobertura territorial em silver.municipio nos {len(avaliados)} alvo(s) avaliados."

    return {
        "codigo": "K4",
        "nome": "Chave territorial",
        "status": status_geral,
        "criterio": criterio,
        "resumo": resumo,
        "detalhes": {"alvos": resultados},
    }


# =====================================================================
# K5. SENHA FORA DO GIT
# =====================================================================


def _token_senha_seguro(token: str) -> bool:
    """Retorna True se o valor for vazio ou referencia pura a variavel de ambiente."""
    limpo = token.strip()
    if len(limpo) >= 2 and limpo[0] == limpo[-1] and limpo[0] in ('"', "'"):
        limpo = limpo[1:-1].strip()
    if limpo == "":
        return True
    return RE_REF_VAR_AMBIENTE.fullmatch(limpo) is not None


def _valor_senha_e_vazio(linha: str) -> bool:
    """Retorna True apenas se todas as atribuicoes na linha forem vazias ou referencias de env."""
    matches = list(RE_TOKEN_SENHA.finditer(linha))
    if not matches:
        return True
    return all(_token_senha_seguro(m.group(1)) for m in matches)


def _mascarar_linha_senha(linha: str) -> str:
    """Mascara eventual valor sensivel para nao vazar credenciais no log da auditoria."""
    return RE_VALOR_SENHA.sub(lambda m: m.group(0).split("=", 1)[0] + "=***", linha)


def verificar_k5_senha_fora_do_git(repo_dir: Path) -> dict[str, Any]:
    """K5: executa git grep -i buscando credenciais atribuidas no repositorio."""
    criterio = "nada alem de variavel vazia"
    cmd = ["git", "-C", str(repo_dir), "grep", "-n", "-i", PADRAO_SENHA_K5]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)

    # git grep retorna 0 se encontrou, 1 se nao encontrou nada, >1 em erro real (ex.: nao e repo git)
    if proc.returncode > 1:
        return {
            "codigo": "K5",
            "nome": "Senha fora do git",
            "status": "reprovado",
            "criterio": criterio,
            "resumo": f"Erro ao executar git grep em {repo_dir}: {proc.stderr.strip()}",
            "detalhes": {"returncode": proc.returncode},
        }

    vazias: list[dict[str, Any]] = []
    nao_vazias: list[dict[str, Any]] = []

    if proc.returncode == 0:
        for linha_raw in proc.stdout.splitlines():
            partes = linha_raw.split(":", 2)
            if len(partes) != 3:
                continue
            arquivo, num_linha, conteudo = partes
            item = {
                "arquivo": arquivo,
                "linha": int(num_linha),
                "trecho": conteudo.strip() if _valor_senha_e_vazio(conteudo) else _mascarar_linha_senha(conteudo.strip()),
            }
            if _valor_senha_e_vazio(conteudo):
                vazias.append(item)
            else:
                nao_vazias.append(item)

    if nao_vazias:
        status = "reprovado"
        resumo = (
            f"Encontrada(s) {len(nao_vazias)} ocorrencia(s) com valor nao vazio "
            "(valores mascarados por seguranca)."
        )
    else:
        status = "aprovado"
        resumo = (
            f"Nenhuma senha preenchida encontrada no Git "
            f"({len(vazias)} ocorrencia(s) de variavel vazia ou referencia de ambiente)."
        )

    return {
        "codigo": "K5",
        "nome": "Senha fora do git",
        "status": status,
        "criterio": criterio,
        "resumo": resumo,
        "detalhes": {
            "repositorio": str(repo_dir),
            "ocorrencias_vazias": vazias,
            "ocorrencias_nao_vazias_mascaradas": nao_vazias,
        },
    }


# =====================================================================
# PLANO PARA O TIME (MODO --plano, SEM BANCO)
# =====================================================================


def imprimir_plano() -> None:
    print("=====================================================================")
    print("SOFIA - CONFERENCIA DE CARGAS (K1 a K5)")
    print("=====================================================================")
    print()
    print("Verificacoes previstas para a conferencia no servidor (quinta 17/12):")
    print("  K1. Cargas fechadas    | controle.carga por (fonte, status)")
    print("                         | Aceitavel: nenhuma iniciada/falhou sem observacao")
    print("  K2. Linhas preservadas | linhas_origem x linhas_carregadas (+ COUNT(*) na bronze)")
    print("                         | Aceitavel: iguais ou diferenca explicada em observacao")
    print("  K3. Contagem x ETL     | contagem no banco x manifesto de cada ETL")
    print("                         | Aceitavel: 100% iguais por recorte de cada fonte")
    print("  K4. Chave territorial  | % de linhas com municipio valido em silver.municipio")
    print("                         | Aceitavel: 100% ou lista completa das excecoes")
    print("  K5. Senha fora do git  | git grep -i por credencial atribuida no repositorio")
    print("                         | Aceitavel: nada alem de variavel vazia")
    print()
    print("Alvos de K3 e pendencias de alinhamento por responsavel:")
    for alvo in ALVOS_K3:
        pend = alvo.pendente_alinhamento or "Pronto (adaptador nativo configurado)"
        print(
            f"  - {alvo.fonte:<12} ({alvo.responsavel:<14}) | recorte: {alvo.recorte:<13} | "
            f"tabela: {alvo.schema}.{alvo.tabela}"
        )
        print(f"      status: {pend}")
    print()
    print("Contrato simples de manifesto esperado em K3 (--manifesto FONTE=CAMINHO):")
    print("  * JSON padrao : {\"contagens\": {\"<chave>\": <qtd_linhas>, ...}}")
    print("                  (SINASC/SIM: ano; SINAN: agravo:ano; IBGE: tabela:ano;")
    print("                   SISAB: tema; SISPRENATAL: nome_do_arquivo.dbc)")
    print("  * CSV padrao  : colunas 'chave,linhas' (ou 'agravo,ano,linhas' / 'tabela,ano,linhas')")
    print("  * SISAB nativo: aceita direto 'data/silver/relatorio_e2_silver.json'")
    print()
    print("Alvos de K4 (validacao contra silver.municipio):")
    for alvo in ALVOS_K4:
        print(f"  - {alvo.nome:<56} [{alvo.responsavel}]")
        if alvo.observacao:
            print(f"      obs: {alvo.observacao}")


# =====================================================================
# RESUMO EM MARKDOWN (OPCIONAL --saida-md, 1 LINHA POR BASE)
# =====================================================================

FONTE_POR_PREFIXO_ALVO_K4: tuple[tuple[str, str], ...] = (
    ("silver.nascimento", "SINASC"),
    ("silver.obito", "SIM"),
    ("silver.notificacao", "SINAN"),
    ("silver.ibge_valor", "IBGE"),
    ("silver.sisab_valor", "SISAB"),
    ("bronze.sisprenatal_raw", "SISPRENATAL"),
    ("silver.sisprenatal_", "SISPRENATAL"),
)


def _fonte_do_alvo_k4(nome_alvo: str) -> str | None:
    for prefixo, fonte in FONTE_POR_PREFIXO_ALVO_K4:
        if nome_alvo.startswith(prefixo):
            return fonte
    return None


def _fmt_int(n: int | None) -> str:
    if n is None:
        return "-"
    return f"{n:,}".replace(",", ".")


def gerar_resumo_markdown(relatorio: dict[str, Any]) -> str:
    """Condensa o relatorio K1..K5 em um resumo Markdown (1 linha por base + pendencias)."""
    por_codigo = {r["codigo"]: r for r in relatorio.get("resultados", [])}
    k1 = por_codigo.get("K1")
    k2 = por_codigo.get("K2")
    k3 = por_codigo.get("K3")
    k4 = por_codigo.get("K4")
    k5 = por_codigo.get("K5")

    linhas: list[str] = [
        "# Conferencia de Cargas - Banco SOFIA (K1 a K5)",
        "",
        f"- **Gerado em (UTC):** `{relatorio.get('gerado_em_utc', '')}`",
        f"- **Checks executados:** `{', '.join(relatorio.get('checks_executados', []))}`",
        f"- **Status geral:** **{str(relatorio.get('status_geral', '')).upper()}**",
        "",
        "## Resumo por base",
        "",
        "| Base | Responsavel | K1 (Cargas) | K2 (Linhas) | K3 (Banco x ETL) | K4 (Territorio) | Linhas no banco |",
        "| :--- | :--- | :--- | :--- | :--- | :--- | ---: |",
    ]

    diferencas: list[tuple[str, str, str, str]] = []

    for alvo_k3 in ALVOS_K3:
        fonte = alvo_k3.fonte
        resp = alvo_k3.responsavel

        # K1 por fonte
        txt_k1 = "-"
        tem_cargas_k1: bool | None = None
        if k1:
            if k1["status"] == "pendente":
                txt_k1 = "pendente"
            else:
                det1 = k1.get("detalhes", {})
                status_f = [
                    r for r in det1.get("por_fonte_status", []) if str(r.get("fonte", "")).upper() == fonte
                ]
                sem_exp = [
                    r for r in det1.get("sem_explicacao", []) if str(r.get("fonte", "")).upper() == fonte
                ]
                com_exp = [
                    r for r in det1.get("com_explicacao", []) if str(r.get("fonte", "")).upper() == fonte
                ]
                tem_cargas_k1 = bool(status_f)
                if not status_f:
                    txt_k1 = "sem cargas"
                    diferencas.append((fonte, "K1", "Nenhuma carga registrada em controle.carga.", resp))
                elif sem_exp:
                    txt_k1 = f"REPROVADO ({len(sem_exp)} s/ obs)"
                    diferencas.append(
                        (
                            fonte,
                            "K1",
                            f"{len(sem_exp)} carga(s) em 'iniciada'/'falhou' sem observacao.",
                            resp,
                        )
                    )
                elif com_exp:
                    txt_k1 = f"atencao ({len(com_exp)} c/ obs)"
                    diferencas.append(
                        (
                            fonte,
                            "K1",
                            f"{len(com_exp)} carga(s) em 'iniciada'/'falhou' com observacao para revisao.",
                            resp,
                        )
                    )
                else:
                    total_c = sum(int(r["qtd"]) for r in status_f)
                    txt_k1 = f"OK ({_fmt_int(total_c)})"

        # K2 por fonte
        txt_k2 = "-"
        if k2:
            if k2["status"] == "pendente":
                txt_k2 = "pendente"
            elif tem_cargas_k1 is False:
                txt_k2 = "sem cargas"
            else:
                det2 = k2.get("detalhes", {})
                div_sem = [
                    r
                    for r in det2.get("divergencias_sem_explicacao", [])
                    if str(r.get("fonte", "")).upper() == fonte
                ]
                div_com = [
                    r
                    for r in det2.get("divergencias_com_explicacao", [])
                    if str(r.get("fonte", "")).upper() == fonte
                ]
                div_br = [
                    r
                    for r in det2.get("divergencias_controle_vs_bronze", [])
                    if str(r.get("fonte", "")).upper() == fonte
                ]
                if div_sem or div_br:
                    txt_k2 = f"REPROVADO ({len(div_sem) + len(div_br)} div)"
                    diferencas.append(
                        (
                            fonte,
                            "K2",
                            f"{len(div_sem)} divergencia(s) origem x carregadas e "
                            f"{len(div_br)} divergencia(s) controle x bronze.",
                            resp,
                        )
                    )
                elif div_com:
                    txt_k2 = f"atencao ({len(div_com)} c/ obs)"
                else:
                    txt_k2 = "OK"

        # K3 por fonte
        txt_k3 = "-"
        linhas_banco_fonte: int | None = None
        if k3:
            item_k3 = next(
                (
                    f
                    for f in k3.get("detalhes", {}).get("fontes", [])
                    if str(f.get("fonte", "")).upper() == fonte
                ),
                None,
            )
            if item_k3 is not None:
                linhas_banco_fonte = item_k3.get("total_linhas_banco")
                st3 = item_k3.get("status", "pendente")
                if st3 == "aprovado":
                    txt_k3 = f"OK ({_fmt_int(item_k3.get('chaves_comparadas'))} chaves)"
                elif st3 == "reprovado":
                    n_div = len(item_k3.get("divergencias", []))
                    txt_k3 = f"REPROVADO ({n_div} div)"
                    diferencas.append(
                        (
                            fonte,
                            "K3",
                            f"{n_div} chave(s) divergente(s) entre banco "
                            f"({_fmt_int(item_k3.get('total_linhas_banco'))}) e manifesto ETL "
                            f"({_fmt_int(item_k3.get('total_linhas_etl'))}).",
                            resp,
                        )
                    )
                else:
                    txt_k3 = "pendente"
                    diferencas.append((fonte, "K3", str(item_k3.get("motivo", "Pendente.")), resp))

        # K4 por fonte (pode ter 1 ou 2 alvos por fonte)
        txt_k4 = "-"
        if k4:
            if k4["status"] == "pendente" and not k4.get("detalhes", {}).get("alvos"):
                txt_k4 = "pendente"
            else:
                alvos_f = [
                    a
                    for a in k4.get("detalhes", {}).get("alvos", [])
                    if _fonte_do_alvo_k4(str(a.get("alvo", ""))) == fonte
                ]
                avaliados_f = [a for a in alvos_f if a.get("status") != "pendente"]
                if not avaliados_f:
                    txt_k4 = "pendente"
                else:
                    min_pct_pre = min(float(a["pct_valido_sobre_preenchidos"]) for a in avaliados_f)
                    max_inv = sum(int(a["linhas_invalidas"]) for a in avaliados_f)
                    max_nul = sum(int(a["linhas_nulas"]) for a in avaliados_f)
                    if max_inv > 0:
                        txt_k4 = f"REPROVADO ({min_pct_pre:.2f}%)"
                        diferencas.append(
                            (
                                fonte,
                                "K4",
                                f"{_fmt_int(max_inv)} linha(s) com municipio fora de silver.municipio.",
                                resp,
                            )
                        )
                    elif max_nul > 0:
                        txt_k4 = f"atencao ({min_pct_pre:.2f}%, {_fmt_int(max_nul)} nulos)"
                    else:
                        txt_k4 = "OK (100%)"

        linhas.append(
            f"| **{fonte}** | {resp} | {txt_k1} | {txt_k2} | {txt_k3} | {txt_k4} | {_fmt_int(linhas_banco_fonte)} |"
        )

    if k5:
        linhas.extend(
            [
                "",
                "## K5 - Senha fora do Git",
                "",
                f"- **Status:** **{str(k5['status']).upper()}** - {k5['resumo']}",
            ]
        )
        if k5["status"] != "aprovado":
            diferencas.append(("REPOSITORIO", "K5", str(k5["resumo"]), "Time"))

    linhas.extend(["", "## Diferencas e pendencias encontradas", ""])
    if diferencas:
        linhas.append("| Base | Check | Descricao | Responsavel | Data |")
        linhas.append("| :--- | :---: | :--- | :--- | :---: |")
        for base, chk, desc, resp in diferencas:
            linhas.append(f"| {base} | {chk} | {desc} | {resp} | a definir |")
    else:
        linhas.append("Nenhuma divergencia ou pendencia encontrada.")

    return "\n".join(linhas) + "\n"


# =====================================================================
# CLI PRINCIPAL
# =====================================================================


def _parsear_manifestos(lista: list[str] | None) -> dict[str, Path]:
    manifestos: dict[str, Path] = {}
    for item in lista or []:
        if "=" not in item:
            raise ValueError(f"Use o formato FONTE=CAMINHO em --manifesto (recebido: {item!r})")
        fonte, caminho = item.split("=", 1)
        manifestos[fonte.strip().upper()] = Path(caminho.strip())
    return manifestos


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Conferencia das cargas no banco SOFIA (verificacoes K1 a K5)."
    )
    parser.add_argument(
        "--plano",
        action="store_true",
        help="exibe o plano de verificacoes K1..K5 e o contrato esperado de cada fonte (nao conecta ao banco)",
    )
    parser.add_argument(
        "--somente-k5",
        action="store_true",
        help="executa apenas K5 (verificacao de senhas no Git, nao conecta ao banco)",
    )
    parser.add_argument(
        "--checks",
        nargs="+",
        choices=["K1", "K2", "K3", "K4", "K5"],
        default=["K1", "K2", "K3", "K4", "K5"],
        help="subconjunto de verificacoes a executar (padrao: K1 K2 K3 K4 K5)",
    )
    parser.add_argument(
        "--dsn",
        type=str,
        default=None,
        help="URL/DSN PostgreSQL opcional (preferir SOFIA_DB_URL, PG* ou SOFIA_DB_*)",
    )
    parser.add_argument(
        "--manifesto",
        action="append",
        default=[],
        help="manifesto de ETL para K3 no formato FONTE=CAMINHO (pode repetir a flag)",
    )
    parser.add_argument(
        "--repo",
        type=Path,
        default=BASE_DIR,
        help="diretorio do repositorio Git para K5 (padrao: raiz do projeto)",
    )
    parser.add_argument(
        "--limite-excecoes-k4",
        type=int,
        default=50,
        help="maximo de codigos invalidos listados por tabela em K4 (padrao: 50)",
    )
    parser.add_argument(
        "--saida-json",
        type=Path,
        default=None,
        help="salva o relatorio estruturado completo em arquivo JSON",
    )
    parser.add_argument(
        "--saida-md",
        type=Path,
        default=None,
        help="salva resumo condensado em Markdown (1 linha por base + pendencias)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    if args.plano:
        imprimir_plano()
        return 0

    checks = ["K5"] if args.somente_k5 else list(dict.fromkeys(args.checks))
    precisa_banco = any(c in checks for c in ("K1", "K2", "K3", "K4"))

    try:
        manifestos = _parsear_manifestos(args.manifesto)
    except ValueError as exc:
        print(f"[erro] {exc}", file=sys.stderr)
        return 2

    resultados: list[dict[str, Any]] = []
    conn = None
    try:
        if precisa_banco:
            conn = conectar_postgres(args.dsn)

        if "K1" in checks:
            resultados.append(verificar_k1_cargas_fechadas(conn))
        if "K2" in checks:
            resultados.append(verificar_k2_linhas_preservadas(conn))
        if "K3" in checks:
            resultados.append(verificar_k3_contagem_vs_etl(conn, manifestos))
        if "K4" in checks:
            resultados.append(verificar_k4_chave_territorial(conn, args.limite_excecoes_k4))
        if "K5" in checks:
            resultados.append(verificar_k5_senha_fora_do_git(args.repo))
    finally:
        if conn is not None:
            conn.close()

    status_set = {r["status"] for r in resultados}
    if "reprovado" in status_set:
        status_geral = "reprovado"
    elif "pendente" in status_set:
        status_geral = "pendente"
    elif "atencao" in status_set:
        status_geral = "atencao"
    else:
        status_geral = "aprovado"

    relatorio = {
        "gerado_em_utc": datetime.now(timezone.utc).isoformat(),
        "status_geral": status_geral,
        "checks_executados": checks,
        "resultados": resultados,
    }

    print("conferencia de cargas SOFIA (K1 a K5):")
    for r in resultados:
        print(f"  [{r['status'].upper():<9}] {r['codigo']} - {r['nome']}: {r['resumo']}")
    print(f"\nstatus geral: {status_geral}")

    if args.saida_json is not None:
        args.saida_json.parent.mkdir(parents=True, exist_ok=True)
        args.saida_json.write_text(
            json.dumps(relatorio, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print(f"relatorio json salvo em: {args.saida_json}")

    if args.saida_md is not None:
        args.saida_md.parent.mkdir(parents=True, exist_ok=True)
        args.saida_md.write_text(
            gerar_resumo_markdown(relatorio),
            encoding="utf-8",
        )
        print(f"resumo markdown salvo em: {args.saida_md}")

    return 1 if status_geral == "reprovado" else 0


if __name__ == "__main__":
    sys.exit(main())

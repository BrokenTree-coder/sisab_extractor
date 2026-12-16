"""Etapa E6: carga do SISAB no banco PostgreSQL SOFIA (bronze -> silver -> conferencia gold).

Card "Semana 2 - 1. Carga do SISAB" (C1 a C3):
  - Le os CSVs brutos da bronze (data/bronze/) e o Parquet padronizado da silver
    (data/silver/silver_sisab_valor.parquet) e carrega via COPY em:
      * controle.carga    (1 linha por arquivo mensal, fonte = 'SISAB')
      * bronze.sisab_raw  (1 linha JSONB por linha municipal do CSV)
      * silver.sisab_valor (formato longo vinculado a id_bronze e id_carga)
  - Como gold.sisab_municipio_ano e gold.sisab_uf_ano sao VIEWs sobre
    silver.sisab_valor (definidas em database/fontes/criar_tabelas_sisab.sql),
    le os Parquets da gold (gold_sisab_municipio_ano.parquet e
    gold_sisab_uf_ano.parquet) ao final e valida automaticamente que as somas
    das views no banco batem 100% com os Parquets da gold.

Uso tipico (mesmo codigo para lotes J de CID e lotes L de Condicao Avaliada):
  # simulacao sem banco (confere arquivos, linhagem bronze x silver e hashes)
  python etl/e6_carregar.py --prefixo-lote J --simular

  # carga dos modulos por CID (lotes J)
  python etl/e6_carregar.py --prefixo-lote J

  # carga do modulo Condicao Avaliada (lotes L - Leticia)
  python etl/e6_carregar.py --prefixo-lote L

Conexao com PostgreSQL (sem gravar senha no codigo ou no Git):
  Prioridade:
    1. --dsn
    2. SOFIA_DB_URL ou DATABASE_URL (util com tunel SSH/port-forward)
    3. SOFIA_DB_HOST, SOFIA_DB_PORT, SOFIA_DB_NAME, SOFIA_DB_USER, SOFIA_DB_PASSWORD
    4. PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD
  Suporta automaticamente psycopg (v3) ou psycopg2.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import os
import re
import sys
import time
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from etl.comum import (
    PADRAO_ARQUIVO_LOTE,
    formatar_caminho,
    info_do_nome,
    normalizar_texto,
    sem_ultimo_pv,
    sha256_arquivo,
)

BRONZE_DIR = BASE_DIR / "data" / "bronze"
SILVER_PARQUET_PATH = BASE_DIR / "data" / "silver" / "silver_sisab_valor.parquet"
GOLD_MUN_PARQUET_PATH = BASE_DIR / "data" / "gold" / "gold_sisab_municipio_ano.parquet"
GOLD_UF_PARQUET_PATH = BASE_DIR / "data" / "gold" / "gold_sisab_uf_ano.parquet"
LOG_DIR = BASE_DIR / "registro"

FONTE = "SISAB"

COLUNAS_BRONZE_COPY = [
    "id_carga",
    "lote",
    "competencia",
    "linha_arquivo",
    "registro",
]

COLUNAS_SILVER_COPY = [
    "id_bronze",
    "id_carga",
    "id_consulta",
    "arquivo",
    "relatorio",
    "tema",
    "tipo_coluna",
    "filtros",
    "nivel",
    "cod_municipio",
    "uf",
    "ano",
    "mes",
    "quadrimestre",
    "competencia",
    "medida",
    "valor",
    "data_geracao",
]

COLUNAS_SILVER_PARQUET = [
    "id_consulta",
    "arquivo",
    "relatorio",
    "tema",
    "tipo_coluna",
    "filtros",
    "nivel",
    "mun",
    "uf",
    "ano",
    "mes",
    "quadrimestre",
    "competencia",
    "medida",
    "valor",
    "data_geracao",
]

MAPA_ENV_CONEXAO: tuple[tuple[str, str, str], ...] = (
    ("SOFIA_DB_HOST", "PGHOST", "host"),
    ("SOFIA_DB_PORT", "PGPORT", "port"),
    ("SOFIA_DB_NAME", "PGDATABASE", "dbname"),
    ("SOFIA_DB_USER", "PGUSER", "user"),
    ("SOFIA_DB_PASSWORD", "PGPASSWORD", "password"),
)

TABELAS_OBRIGATORIAS = (
    "controle.carga",
    "silver.municipio",
    "silver.uf",
    "bronze.sisab_raw",
    "silver.sisab_valor",
    "gold.sisab_municipio_ano",
    "gold.sisab_uf_ano",
)


@dataclass(frozen=True)
class RegistroBronzeCSV:
    """Representa uma linha municipal extraida de um CSV bruto da bronze."""

    linha_arquivo: int
    cod_municipio: str
    registro_json: str


@dataclass(frozen=True)
class ArquivoPlano:
    """Metadados de um CSV da bronze planejado para carga."""

    caminho_csv: Path
    nome_arquivo: str
    lote: str
    tema: str
    competencia: str
    ano: int
    linhas_silver_esperadas: int


# =====================================================================
# UTILITARIOS DE CONEXAO E COPY
# =====================================================================


def mascarar_dsn(dsn: str) -> str:
    """Remove eventual credencial de uma URL PostgreSQL antes de exibir em logs."""
    try:
        partes = urlsplit(dsn)
        if not partes.scheme:
            return re.sub(r"(?i)(password\s*=\s*)(\S+)", r"\1***", dsn)
        netloc = partes.netloc
        if "@" in netloc:
            cred, host = netloc.rsplit("@", 1)
            usuario = cred.split(":", 1)[0]
            netloc = f"{usuario}:***@{host}"
        return urlunsplit((partes.scheme, netloc, partes.path, partes.query, partes.fragment))
    except Exception:  # noqa: BLE001
        return "***"


def resolver_config_conexao(
    dsn: str | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[str | None, dict[str, Any], dict[str, Any]]:
    """Resolve DSN ou kwargs de conexao (SOFIA_DB_URL/DATABASE_URL -> SOFIA_DB_* -> PG*).

    Retorna (dsn_final, kwargs, info_segura_para_log).
    """
    origem = os.environ if env is None else env
    dsn_efetivo = (dsn or "").strip()
    if not dsn_efetivo:
        dsn_efetivo = (origem.get("SOFIA_DB_URL") or origem.get("DATABASE_URL") or "").strip()
    if dsn_efetivo:
        return dsn_efetivo, {}, {"modo": "dsn", "destino": mascarar_dsn(dsn_efetivo)}

    kwargs: dict[str, Any] = {}
    for var_sofia, var_pg, param in MAPA_ENV_CONEXAO:
        val = origem.get(var_sofia)
        if not val:
            val = origem.get(var_pg)
        if val:
            kwargs[param] = val

    info = {k: v for k, v in kwargs.items() if k != "password"}
    info["modo"] = "parametros"
    return None, kwargs, info


def conectar_postgres(dsn: str | None = None) -> tuple[Any, dict[str, Any]]:
    """Abre conexao PostgreSQL com psycopg (v3) ou psycopg2."""
    dsn_final, kwargs, info = resolver_config_conexao(dsn)
    erros: list[str] = []

    try:
        import psycopg  # type: ignore[import-not-found]

        conn = psycopg.connect(dsn_final) if dsn_final else psycopg.connect(**kwargs)
        return conn, info
    except ImportError as exc:
        erros.append(f"psycopg: {exc}")

    try:
        import psycopg2  # type: ignore[import-not-found]

        conn = psycopg2.connect(dsn_final) if dsn_final else psycopg2.connect(**kwargs)
        return conn, info
    except ImportError as exc:
        erros.append(f"psycopg2: {exc}")

    raise RuntimeError(
        "Nenhum driver PostgreSQL instalado (instale 'psycopg[binary]' ou 'psycopg2-binary'). "
        f"Detalhes: {'; '.join(erros)}"
    )


def copiar_csv(
    cur: Any,
    tabela: str,
    colunas: list[str],
    linhas: Iterable[Iterable[Any]],
) -> int:
    """Executa COPY ... FROM STDIN (FORMAT csv) compativel com psycopg2 e psycopg v3."""
    buf = io.StringIO()
    escritor = csv.writer(buf, lineterminator="\n")
    total = 0
    for linha in linhas:
        escritor.writerow(["\\N" if v is None else v for v in linha])
        total += 1
    if total == 0:
        return 0

    sql = f"COPY {tabela} ({', '.join(colunas)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')"
    if hasattr(cur, "copy_expert"):
        buf.seek(0)
        cur.copy_expert(sql, buf)
    elif hasattr(cur, "copy"):
        with cur.copy(sql) as copy:
            copy.write(buf.getvalue())
    else:
        raise RuntimeError("Cursor do driver PostgreSQL nao suporta COPY (copy_expert/copy).")
    return total


# =====================================================================
# LEITURA DA BRONZE (CSV) E DA SILVER (PARQUET)
# =====================================================================


def _limpar_texto_json(valor: str) -> str:
    # PostgreSQL rejeita byte nulo (0x00) em JSONB
    return valor.replace("\x00", "")


def extrair_linhas_bronze_csv(caminho_csv: Path) -> list[RegistroBronzeCSV]:
    """Extrai linhas municipais de um CSV bruto do SISAB preservando todos os campos em JSONB."""
    linhas = caminho_csv.read_bytes().decode("latin-1", errors="replace").splitlines()

    idx_cabecalho = None
    for idx, linha in enumerate(linhas):
        if ";" not in linha:
            continue
        colunas_norm = [normalizar_texto(c) for c in sem_ultimo_pv(linha).split(";")]
        if "ibge" in colunas_norm and ("municipio" in colunas_norm or "uf" in colunas_norm):
            idx_cabecalho = idx
            break

    if idx_cabecalho is None:
        raise ValueError(f"{caminho_csv.name}: cabecalho tabular 'Uf;Ibge;Municipio;' nao encontrado")

    cabecalho_raw = [_limpar_texto_json(c.strip()) for c in sem_ultimo_pv(linhas[idx_cabecalho]).split(";")]
    colunas_norm = [normalizar_texto(c) for c in cabecalho_raw]
    if "ibge" not in colunas_norm:
        raise ValueError(f"{caminho_csv.name}: coluna IBGE ausente no cabecalho")
    idx_ibge = colunas_norm.index("ibge")
    num_colunas_esperado = len(cabecalho_raw)

    registros: list[RegistroBronzeCSV] = []
    vistos_mun: set[str] = set()
    linha_arquivo = 0

    for linha in linhas[idx_cabecalho + 1 :]:
        stripada = linha.strip()
        if not stripada:
            continue

        norm = normalizar_texto(stripada)
        if norm.startswith("fonte:") or norm.startswith("dado gerado em:"):
            break

        campos = [_limpar_texto_json(c.strip()) for c in sem_ultimo_pv(linha).split(";")]
        if not campos:
            continue
        if normalizar_texto(campos[0]).startswith("total"):
            continue
        if idx_ibge >= len(campos):
            continue

        ibge_bruto = campos[idx_ibge]
        if not (ibge_bruto.isdigit() and len(ibge_bruto) in (6, 7)):
            continue

        if len(campos) != num_colunas_esperado:
            raise ValueError(
                f"{caminho_csv.name}: linha com {len(campos)} campos, esperado {num_colunas_esperado}"
            )

        cod_mun = ibge_bruto[:6]
        if cod_mun in vistos_mun:
            raise ValueError(
                f"{caminho_csv.name}: municipio duplicado no mesmo CSV ({cod_mun})"
            )
        vistos_mun.add(cod_mun)

        linha_arquivo += 1
        obj = {
            col: val
            for col, val in zip(cabecalho_raw, campos)
            if col
        }
        registros.append(
            RegistroBronzeCSV(
                linha_arquivo=linha_arquivo,
                cod_municipio=cod_mun,
                registro_json=json.dumps(obj, ensure_ascii=False),
            )
        )

    return registros


def carregar_silver_por_arquivo(
    silver_parquet_path: Path,
) -> dict[str, list[dict[str, Any]]]:
    """Le silver_sisab_valor.parquet e agrupa linhas por nome do arquivo CSV de origem."""
    import pyarrow.parquet as pq

    if not silver_parquet_path.exists():
        raise FileNotFoundError(f"Parquet da silver nao encontrado: {silver_parquet_path}")

    pf = pq.ParquetFile(silver_parquet_path)
    disponiveis = set(pf.schema_arrow.names)
    faltantes = [c for c in COLUNAS_SILVER_PARQUET if c not in disponiveis]
    if faltantes:
        raise ValueError(
            f"Colunas ausentes em {silver_parquet_path}: {', '.join(faltantes)}"
        )

    por_arquivo: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for batch in pf.iter_batches(batch_size=65536, columns=COLUNAS_SILVER_PARQUET):
        dados = batch.to_pydict()
        n = batch.num_rows
        for i in range(n):
            arq = str(dados["arquivo"][i])
            por_arquivo[arq].append({col: dados[col][i] for col in COLUNAS_SILVER_PARQUET})
    return dict(por_arquivo)


def _inferir_competencia_arquivo(
    caminho_csv: Path,
    linhas_silver: list[dict[str, Any]],
) -> str:
    match_lote = PADRAO_ARQUIVO_LOTE.match(caminho_csv.name)
    if match_lote:
        return match_lote.group("competencia")
    if linhas_silver:
        comp = str(linhas_silver[0]["competencia"]).strip()
        if re.fullmatch(r"\d{6}", comp):
            return comp
    raise ValueError(
        f"{caminho_csv.name}: nao foi possivel determinar competencia AAAAMM pelo nome nem pela silver"
    )


def montar_plano_carga(
    bronze_dir: Path,
    silver_por_arquivo: dict[str, list[dict[str, Any]]],
    prefixo_lote: str | None = None,
    lotes: set[str] | None = None,
    temas: set[str] | None = None,
) -> list[ArquivoPlano]:
    """Descobre CSVs na bronze, aplica filtros opcionais e valida consistencia com a silver."""
    if not bronze_dir.exists():
        raise FileNotFoundError(f"Diretorio da bronze nao encontrado: {bronze_dir}")

    csvs = sorted(bronze_dir.rglob("*.csv"))
    if not csvs:
        raise FileNotFoundError(f"Nenhum CSV encontrado em {bronze_dir}")

    csv_por_nome: dict[str, Path] = {}
    for caminho in csvs:
        if caminho.name in csv_por_nome:
            raise ValueError(
                f"Arquivo CSV duplicado em subpastas da bronze: {caminho.name} "
                f"({csv_por_nome[caminho.name]} e {caminho})"
            )
        csv_por_nome[caminho.name] = caminho

    prefixo_norm = prefixo_lote.strip().upper() if prefixo_lote else None
    lotes_norm = {l.strip().upper() for l in lotes if l.strip()} if lotes else None
    temas_norm = {t.strip().lower() for t in temas if t.strip()} if temas else None

    plano: list[ArquivoPlano] = []
    for nome_csv, caminho in sorted(csv_por_nome.items()):
        tema_nome, lote_nome = info_do_nome(nome_csv)
        linhas_s = silver_por_arquivo.get(nome_csv, [])
        lote = str(linhas_s[0]["id_consulta"]).strip().upper() if linhas_s else lote_nome.upper()
        tema = str(linhas_s[0]["tema"]).strip().lower() if linhas_s else tema_nome.lower()

        if prefixo_norm and not lote.startswith(prefixo_norm):
            continue
        if lotes_norm and lote not in lotes_norm:
            continue
        if temas_norm and tema not in temas_norm:
            continue

        competencia = _inferir_competencia_arquivo(caminho, linhas_s)
        plano.append(
            ArquivoPlano(
                caminho_csv=caminho,
                nome_arquivo=nome_csv,
                lote=lote,
                tema=tema,
                competencia=competencia,
                ano=int(competencia[:4]),
                linhas_silver_esperadas=len(linhas_s),
            )
        )

    # Garante que nenhum arquivo presente na silver (dentro dos filtros) esteja ausente na bronze
    for nome_arq, linhas_s in sorted(silver_por_arquivo.items()):
        if not linhas_s:
            continue
        lote = str(linhas_s[0]["id_consulta"]).strip().upper()
        tema = str(linhas_s[0]["tema"]).strip().lower()
        if prefixo_norm and not lote.startswith(prefixo_norm):
            continue
        if lotes_norm and lote not in lotes_norm:
            continue
        if temas_norm and tema not in temas_norm:
            continue
        if nome_arq not in csv_por_nome:
            raise FileNotFoundError(
                f"Arquivo presente na silver ({nome_arq}) nao encontrado em {bronze_dir}"
            )

    plano.sort(key=lambda item: (item.lote, item.competencia, item.nome_arquivo))
    return plano


# =====================================================================
# OPERACOES NO BANCO (CONTROLE, BRONZE, SILVER E CONFERENCIA GOLD)
# =====================================================================


def verificar_banco(cur: Any) -> dict[str, Any]:
    """Confere existencia das tabelas/views obrigatorias, silver.municipio e privilegios."""
    cur.execute(
        """
        SELECT table_schema || '.' || table_name
        FROM information_schema.tables
        WHERE table_schema IN ('controle', 'bronze', 'silver', 'gold')
        """
    )
    existentes = {r[0] for r in cur.fetchall()}
    faltantes = [t for t in TABELAS_OBRIGATORIAS if t not in existentes]
    if faltantes:
        raise SystemExit(
            f"Objetos ausentes no banco: {faltantes}. "
            "Aplique criar_tabelas_sofia_revisado.sql, 00_ajustar_controle_carga.sql e "
            "criar_tabelas_sisab.sql antes da carga."
        )

    cur.execute("SELECT COUNT(*) FROM silver.municipio")
    n_municipios = int(cur.fetchone()[0])
    if n_municipios == 0:
        raise SystemExit(
            "silver.municipio esta vazia: rode database/carregar_referencias.py antes da carga."
        )

    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'controle' AND table_name = 'carga'
        """
    )
    colunas_carga = {r[0] for r in cur.fetchall()}

    cur.execute("SELECT has_table_privilege('controle.carga', 'UPDATE')")
    pode_atualizar = bool(cur.fetchone()[0])

    return {
        "n_municipios": n_municipios,
        "colunas_carga": colunas_carga,
        "pode_atualizar": pode_atualizar,
    }


def carga_existente(cur: Any, arquivo: str, hash_arquivo: str) -> tuple[int, str] | None:
    cur.execute(
        """
        SELECT id_carga, status
        FROM controle.carga
        WHERE fonte = %s AND arquivo = %s AND hash_arquivo = %s
        """,
        (FONTE, arquivo, hash_arquivo),
    )
    row = cur.fetchone()
    return (int(row[0]), str(row[1])) if row else None


def abrir_carga(
    cur: Any,
    info_banco: dict[str, Any],
    ano: int,
    arquivo: str,
    hash_arquivo: str,
    linhas_origem: int,
) -> int:
    pode_atualizar = info_banco["pode_atualizar"]
    colunas_disponiveis = info_banco["colunas_carga"]

    dados: dict[str, Any] = {
        "fonte": FONTE,
        "ano": ano,
        "uf": None,
        "arquivo": arquivo,
        "hash_arquivo": hash_arquivo,
        "linhas_origem": linhas_origem,
        "status": "iniciada" if pode_atualizar else "concluida",
    }
    if not pode_atualizar:
        dados["linhas_carregadas"] = linhas_origem
        dados["concluida_em"] = datetime.now(timezone.utc)

    dados = {k: v for k, v in dados.items() if k in colunas_disponiveis}
    cols_sql = ", ".join(dados.keys())
    placeholders = ", ".join(["%s"] * len(dados))
    cur.execute(
        f"INSERT INTO controle.carga ({cols_sql}) VALUES ({placeholders}) RETURNING id_carga",
        tuple(dados.values()),
    )
    return int(cur.fetchone()[0])


def fechar_carga(
    cur: Any,
    info_banco: dict[str, Any],
    id_carga: int,
    linhas_carregadas: int,
    observacao: dict[str, Any],
) -> None:
    if not info_banco["pode_atualizar"]:
        return
    colunas_disponiveis = info_banco["colunas_carga"]
    sets = ["status = 'concluida'"]
    vals: list[Any] = []
    if "linhas_carregadas" in colunas_disponiveis:
        sets.append("linhas_carregadas = %s")
        vals.append(linhas_carregadas)
    if "concluida_em" in colunas_disponiveis:
        sets.append("concluida_em = now()")
    if "observacao" in colunas_disponiveis:
        sets.append("observacao = %s")
        vals.append(json.dumps(observacao, ensure_ascii=False))
    cur.execute(
        f"UPDATE controle.carga SET {', '.join(sets)} WHERE id_carga = %s",
        tuple(vals + [id_carga]),
    )


def carregar_um_arquivo(
    cur: Any,
    info_banco: dict[str, Any],
    item: ArquivoPlano,
    linhas_silver: list[dict[str, Any]],
) -> dict[str, Any]:
    """Carrega um CSV da bronze e suas linhas da silver dentro da transacao ativa."""
    hash_csv = sha256_arquivo(item.caminho_csv)
    res: dict[str, Any] = {
        "lote": item.lote,
        "tema": item.tema,
        "competencia": item.competencia,
        "ano": item.ano,
        "arquivo": item.nome_arquivo,
        "hash_arquivo": hash_csv,
        "linhas_silver_parquet": len(linhas_silver),
    }

    existente = carga_existente(cur, item.nome_arquivo, hash_csv)
    if existente is not None:
        id_existente, status_existente = existente
        res["id_carga"] = id_existente
        if status_existente == "concluida":
            res["situacao"] = "ja_concluida"
            return res
        res["situacao"] = f"bloqueado_status_{status_existente}"
        res["erro"] = (
            f"carga anterior id_carga={id_existente} esta com status='{status_existente}' "
            "para o mesmo (fonte, arquivo, hash_arquivo)"
        )
        return res

    t0 = time.monotonic()
    linhas_bronze = extrair_linhas_bronze_csv(item.caminho_csv)
    n_origem = len(linhas_bronze)
    res["linhas_origem"] = n_origem

    id_carga = abrir_carga(
        cur=cur,
        info_banco=info_banco,
        ano=item.ano,
        arquivo=item.nome_arquivo,
        hash_arquivo=hash_csv,
        linhas_origem=n_origem,
    )
    res["id_carga"] = id_carga

    # 1. COPY -> bronze.sisab_raw
    copiar_csv(
        cur,
        "bronze.sisab_raw",
        COLUNAS_BRONZE_COPY,
        (
            (id_carga, item.lote, item.competencia, reg.linha_arquivo, reg.registro_json)
            for reg in linhas_bronze
        ),
    )

    cur.execute(
        "SELECT linha_arquivo, id_bronze FROM bronze.sisab_raw WHERE id_carga = %s",
        (id_carga,),
    )
    id_por_linha = {int(linha_arq): int(id_b) for linha_arq, id_b in cur.fetchall()}
    no_bronze = len(id_por_linha)
    if no_bronze != n_origem:
        raise RuntimeError(
            f"{item.nome_arquivo}: divergencia na bronze (origem={n_origem}, banco={no_bronze})"
        )

    id_bronze_por_mun = {
        reg.cod_municipio: id_por_linha[reg.linha_arquivo]
        for reg in linhas_bronze
    }

    # 2. COPY -> silver.sisab_valor (vinculando id_bronze exato por municipio)
    linhas_para_silver: list[tuple[Any, ...]] = []
    for row in linhas_silver:
        cod_mun = str(row["mun"]).strip()
        if cod_mun not in id_bronze_por_mun:
            raise RuntimeError(
                f"{item.nome_arquivo}: municipio {cod_mun!r} presente na silver "
                "nao encontrado nas linhas municipais do CSV da bronze"
            )
        linhas_para_silver.append(
            (
                id_bronze_por_mun[cod_mun],
                id_carga,
                str(row["id_consulta"]).strip(),
                str(row["arquivo"]).strip(),
                str(row["relatorio"]).strip(),
                str(row["tema"]).strip(),
                str(row["tipo_coluna"]).strip(),
                row["filtros"] if row["filtros"] is not None else None,
                str(row["nivel"]).strip(),
                cod_mun,
                str(row["uf"]).strip().upper(),
                int(row["ano"]),
                int(row["mes"]),
                str(row["quadrimestre"]).strip().upper(),
                str(row["competencia"]).strip(),
                str(row["medida"]).strip(),
                int(row["valor"]),
                row["data_geracao"] if row["data_geracao"] is not None else None,
            )
        )

    copiar_csv(cur, "silver.sisab_valor", COLUNAS_SILVER_COPY, linhas_para_silver)

    cur.execute("SELECT COUNT(*) FROM silver.sisab_valor WHERE id_carga = %s", (id_carga,))
    na_silver = int(cur.fetchone()[0])
    if na_silver != len(linhas_silver):
        raise RuntimeError(
            f"{item.nome_arquivo}: divergencia na silver "
            f"(parquet={len(linhas_silver)}, banco={na_silver})"
        )

    fechar_carga(
        cur=cur,
        info_banco=info_banco,
        id_carga=id_carga,
        linhas_carregadas=no_bronze,
        observacao={
            "lote": item.lote,
            "tema": item.tema,
            "competencia": item.competencia,
            "linhas_bronze": no_bronze,
            "linhas_silver": na_silver,
        },
    )

    res["linhas_bronze"] = no_bronze
    res["linhas_silver"] = na_silver
    res["situacao"] = "concluida"
    res["segundos"] = round(time.monotonic() - t0, 3)
    return res


def _ler_somas_parquet_gold(caminho: Path, colunas_chave: set[str]) -> tuple[int, dict[str, int]]:
    """Retorna (num_rows, {coluna_indicador: soma_int}) de um Parquet da gold."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    tabela = pq.read_table(caminho)
    somas: dict[str, int] = {}
    for nome in tabela.column_names:
        if nome in colunas_chave:
            continue
        soma_scalar = pc.sum(tabela[nome]).as_py()
        somas[nome] = int(soma_scalar or 0)
    return tabela.num_rows, somas


def validar_views_gold(
    cur: Any,
    gold_mun_path: Path | None,
    gold_uf_path: Path | None,
    carga_parcial: bool = False,
) -> dict[str, Any]:
    """Confere as VIEWs gold.sisab_municipio_ano e gold.sisab_uf_ano contra os Parquets da gold."""
    resultado: dict[str, Any] = {
        "status": "aprovado",
        "carga_parcial": carga_parcial,
        "views": {},
    }

    alvos = [
        ("gold.sisab_municipio_ano", gold_mun_path, {"mun", "cod_municipio", "uf", "ano"}),
        ("gold.sisab_uf_ano", gold_uf_path, {"uf", "ano"}),
    ]

    for nome_view, caminho_parquet, chaves in alvos:
        if caminho_parquet is None or not caminho_parquet.exists():
            resultado["views"][nome_view] = {
                "status": "ignorado",
                "motivo": f"Parquet da gold nao encontrado ({caminho_parquet})",
            }
            continue

        schema, tabela = nome_view.split(".", 1)
        cur.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position
            """,
            (schema, tabela),
        )
        colunas_view = [str(r[0]) for r in cur.fetchall()]
        colunas_view_set = set(colunas_view)

        n_parquet, somas_parquet = _ler_somas_parquet_gold(caminho_parquet, chaves)
        colunas_comuns = [c for c in somas_parquet if c in colunas_view_set]
        colunas_so_parquet = sorted(c for c in somas_parquet if c not in colunas_view_set)

        exprs_soma = [f"COALESCE(SUM({col}), 0)::bigint" for col in colunas_comuns]
        sql = f"SELECT COUNT(*)::bigint" + (f", {', '.join(exprs_soma)}" if exprs_soma else "") + f" FROM {nome_view}"
        cur.execute(sql)
        linha_banco = cur.fetchone()
        n_banco = int(linha_banco[0])
        somas_banco = {
            col: int(linha_banco[idx + 1])
            for idx, col in enumerate(colunas_comuns)
        }

        divergencias_soma: list[dict[str, Any]] = []
        for col in colunas_comuns:
            if somas_banco[col] != somas_parquet[col]:
                divergencias_soma.append(
                    {
                        "coluna": col,
                        "banco": somas_banco[col],
                        "parquet": somas_parquet[col],
                        "diferenca": somas_banco[col] - somas_parquet[col],
                    }
                )

        # Em carga parcial (ex.: lotes L somando-se aos J ja no banco), o banco pode
        # ter mais linhas de (municipio, ano) do que um parquet parcial; ainda assim,
        # as somas das colunas presentes no parquet devem bater exatamente.
        status_view = "aprovado"
        if divergencias_soma:
            status_view = "reprovado"
        elif not carga_parcial and n_banco != n_parquet:
            # Se o banco ja tiver outros lotes (ex.: L alem de J), sinaliza atencao mesmo com somas iguais
            status_view = "atencao"

        if status_view == "reprovado":
            resultado["status"] = "reprovado"
        elif status_view == "atencao" and resultado["status"] == "aprovado":
            resultado["status"] = "atencao"

        resultado["views"][nome_view] = {
            "status": status_view,
            "parquet": formatar_caminho(caminho_parquet, BASE_DIR),
            "linhas_banco": n_banco,
            "linhas_parquet": n_parquet,
            "colunas_comparadas": colunas_comuns,
            "colunas_somente_no_parquet": colunas_so_parquet,
            "somas_banco": somas_banco,
            "somas_parquet": {c: somas_parquet[c] for c in colunas_comuns},
            "divergencias_soma": divergencias_soma,
        }

    return resultado


# =====================================================================
# CLI PRINCIPAL
# =====================================================================


def _parse_lista_csv(valor: str | None) -> set[str] | None:
    if not valor:
        return None
    itens = {p.strip() for p in re.split(r"[,\s]+", valor) if p.strip()}
    return itens or None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Etapa E6: carrega bronze (CSV) e silver (Parquet) do SISAB no PostgreSQL via COPY "
            "e confere as views gold contra os Parquets da gold."
        )
    )
    parser.add_argument("--bronze-dir", type=Path, default=BRONZE_DIR)
    parser.add_argument("--silver", type=Path, default=SILVER_PARQUET_PATH)
    parser.add_argument("--gold-mun", type=Path, default=GOLD_MUN_PARQUET_PATH)
    parser.add_argument("--gold-uf", type=Path, default=GOLD_UF_PARQUET_PATH)
    parser.add_argument(
        "--prefixo-lote",
        type=str,
        default=None,
        help="filtra lotes pelo prefixo (ex.: J para CIDs ou L para Condicao Avaliada)",
    )
    parser.add_argument(
        "--lotes",
        type=str,
        default=None,
        help="lista de lotes exatos separados por virgula (ex.: J0001,J0002)",
    )
    parser.add_argument(
        "--temas",
        type=str,
        default=None,
        help="lista de temas separados por virgula (ex.: sifg,sifc,condicao)",
    )
    parser.add_argument(
        "--dsn",
        type=str,
        default=None,
        help="URL/DSN PostgreSQL opcional (preferir SOFIA_DB_URL, SOFIA_DB_* ou PG*)",
    )
    parser.add_argument(
        "--simular",
        action="store_true",
        help="valida arquivos, linhagem bronze x silver e hashes sem conectar ao banco",
    )
    parser.add_argument(
        "--sem-validar-gold",
        action="store_true",
        help="pula a conferencia final das views gold contra os Parquets da gold",
    )
    parser.add_argument(
        "--saida-log",
        type=Path,
        default=None,
        help="caminho do log JSON da carga (padrao: registro/carga_sisab_<timestamp>.json)",
    )
    return parser.parse_args()


def executar_simulacao(
    plano: list[ArquivoPlano],
    silver_por_arquivo: dict[str, list[dict[str, Any]]],
) -> int:
    """Executa validacao completa offline (sem banco) da bronze x silver."""
    resumo_lote: dict[str, dict[str, Any]] = {}
    erros: list[str] = []

    for item in plano:
        linhas_s = silver_por_arquivo.get(item.nome_arquivo, [])
        try:
            linhas_b = extrair_linhas_bronze_csv(item.caminho_csv)
            muns_b = {r.cod_municipio for r in linhas_b}
            muns_ausentes = sorted({str(r["mun"]).strip() for r in linhas_s} - muns_b)
            if muns_ausentes:
                raise ValueError(
                    f"municipios na silver ausentes no CSV da bronze: {muns_ausentes[:5]}"
                )
            _ = sha256_arquivo(item.caminho_csv)
        except Exception as exc:  # noqa: BLE001
            erros.append(f"{item.nome_arquivo}: {exc}")
            continue

        grupo = resumo_lote.setdefault(
            item.lote,
            {
                "tema": item.tema,
                "arquivos": 0,
                "linhas_bronze": 0,
                "linhas_silver": 0,
                "comp_min": item.competencia,
                "comp_max": item.competencia,
            },
        )
        grupo["arquivos"] += 1
        grupo["linhas_bronze"] += len(linhas_b)
        grupo["linhas_silver"] += len(linhas_s)
        grupo["comp_min"] = min(grupo["comp_min"], item.competencia)
        grupo["comp_max"] = max(grupo["comp_max"], item.competencia)

    print("simulacao e6 (carga SISAB - sem banco):")
    total_arq = 0
    total_b = 0
    total_s = 0
    for lote, info in sorted(resumo_lote.items()):
        total_arq += info["arquivos"]
        total_b += info["linhas_bronze"]
        total_s += info["linhas_silver"]
        print(
            f"  - {lote} ({info['tema']:<10}) | arquivos={info['arquivos']:>4} | "
            f"bronze={info['linhas_bronze']:>6} | silver={info['linhas_silver']:>6} | "
            f"periodo={info['comp_min']}..{info['comp_max']}"
        )
    print(f"totais: arquivos={total_arq} | bronze={total_b} | silver={total_s} | erros={len(erros)}")
    if erros:
        for err in erros[:20]:
            print(f"  [erro] {err}", file=sys.stderr)
        return 1
    return 0


def main() -> int:
    args = parse_args()
    lotes_filtro = _parse_lista_csv(args.lotes)
    temas_filtro = _parse_lista_csv(args.temas)

    silver_por_arquivo = carregar_silver_por_arquivo(args.silver)
    plano = montar_plano_carga(
        bronze_dir=args.bronze_dir,
        silver_por_arquivo=silver_por_arquivo,
        prefixo_lote=args.prefixo_lote,
        lotes=lotes_filtro,
        temas=temas_filtro,
    )

    if not plano:
        print("[erro] nenhum arquivo selecionado para carga com os filtros informados.", file=sys.stderr)
        return 1

    if args.simular:
        return executar_simulacao(plano, silver_por_arquivo)

    agora = datetime.now(timezone.utc)
    t_inicio = time.monotonic()
    destino_log = args.saida_log or (LOG_DIR / f"carga_sisab_{agora.strftime('%Y%m%d_%H%M%S')}.json")

    log: dict[str, Any] = {
        "etapa": "E6_carregar_sisab",
        "inicio_utc": agora.isoformat(timespec="seconds"),
        "filtros": {
            "prefixo_lote": args.prefixo_lote,
            "lotes": sorted(lotes_filtro) if lotes_filtro else None,
            "temas": sorted(temas_filtro) if temas_filtro else None,
        },
        "entradas": {
            "bronze_dir": formatar_caminho(args.bronze_dir, BASE_DIR),
            "silver_parquet": formatar_caminho(args.silver, BASE_DIR),
            "gold_mun_parquet": formatar_caminho(args.gold_mun, BASE_DIR),
            "gold_uf_parquet": formatar_caminho(args.gold_uf, BASE_DIR),
        },
        "arquivos": [],
    }

    conn, info_conn = conectar_postgres(args.dsn)
    log["banco"] = info_conn
    codigo_saida = 0

    try:
        with conn.cursor() as cur:
            info_banco = verificar_banco(cur)
            log["modo_controle"] = (
                "iniciada->concluida"
                if info_banco["pode_atualizar"]
                else "concluida na mesma transacao"
            )
            log["municipios_referencia"] = info_banco["n_municipios"]
        conn.commit()

        concluidos = 0
        pulados = 0
        falhas = 0
        total_bronze_novos = 0
        total_silver_novos = 0

        print(f"e6 SISAB: iniciando carga de {len(plano)} arquivo(s)...")
        for idx, item in enumerate(plano, start=1):
            linhas_s = silver_por_arquivo.get(item.nome_arquivo, [])
            try:
                with conn.cursor() as cur:
                    r = carregar_um_arquivo(cur, info_banco, item, linhas_s)
                if r["situacao"].startswith("bloqueado_"):
                    conn.rollback()
                    falhas += 1
                    codigo_saida = 1
                else:
                    conn.commit()
                    if r["situacao"] == "concluida":
                        concluidos += 1
                        total_bronze_novos += int(r.get("linhas_bronze", 0))
                        total_silver_novos += int(r.get("linhas_silver", 0))
                    else:
                        pulados += 1
            except Exception as exc:  # noqa: BLE001
                conn.rollback()
                falhas += 1
                codigo_saida = 1
                r = {
                    "lote": item.lote,
                    "tema": item.tema,
                    "competencia": item.competencia,
                    "ano": item.ano,
                    "arquivo": item.nome_arquivo,
                    "situacao": "falhou",
                    "erro": f"{type(exc).__name__}: {exc}",
                }
                print(f"  [falhou] {item.nome_arquivo}: {r['erro']}", file=sys.stderr)

            log["arquivos"].append(r)
            if idx % 100 == 0 or idx == len(plano):
                print(
                    f"  progresso: {idx}/{len(plano)} | concluidos={concluidos} | "
                    f"ja_concluidos={pulados} | falhas={falhas}"
                )

        if not args.sem_validar_gold:
            carga_parcial = bool(args.prefixo_lote or lotes_filtro or temas_filtro)
            with conn.cursor() as cur:
                validacao_gold = validar_views_gold(
                    cur=cur,
                    gold_mun_path=args.gold_mun,
                    gold_uf_path=args.gold_uf,
                    carga_parcial=carga_parcial,
                )
            conn.commit()
            log["validacao_gold"] = validacao_gold
            print(f"validacao gold (views x parquets): {validacao_gold['status'].upper()}")
            for nome_v, info_v in validacao_gold["views"].items():
                print(
                    f"  - {nome_v}: {info_v['status']} | "
                    f"linhas banco={info_v.get('linhas_banco')} parquet={info_v.get('linhas_parquet')}"
                )
            if validacao_gold["status"] == "reprovado":
                codigo_saida = 1

        log["totais"] = {
            "arquivos_planejados": len(plano),
            "concluidos_agora": concluidos,
            "ja_concluidos": pulados,
            "falhas": falhas,
            "linhas_bronze_carregadas_agora": total_bronze_novos,
            "linhas_silver_carregadas_agora": total_silver_novos,
            "duracao_segundos": round(time.monotonic() - t_inicio, 2),
        }
    finally:
        conn.close()
        log["fim_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        log["status"] = "aprovado" if codigo_saida == 0 else "reprovado"
        destino_log.parent.mkdir(parents=True, exist_ok=True)
        destino_log.write_text(
            json.dumps(log, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print(f"log da carga salvo em: {destino_log}")

    print(
        f"e6 SISAB finalizado: status={log['status']} | "
        f"duracao={log.get('totais', {}).get('duracao_segundos', 0)}s"
    )
    return codigo_saida


if __name__ == "__main__":
    sys.exit(main())

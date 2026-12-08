"""Etapa E2: padroniza CSVs da camada bronze do SISAB para a camada silver em formato longo.

Combina o rigor de auditoria/validacao por linha com escrita em streaming via PyArrow Parquet
(formato principal, compressao zstd e esquema tipado), mantendo compatibilidade com registro
de consultas, relatorio JSON da etapa e exportacao opcional para CSV (--csv).

Suporta tanto relatorios por CIAP/CID quanto por Problema/Condicao Avaliada.
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from etl.comum import (
    MESES_PT,
    PADRAO_ARQUIVO_LOTE,
    PADRAO_ID_SUFIXO,
    calcular_quadrimestre,
    formatar_caminho,
    info_do_nome,
    normalizar_texto,
    parsear_valor_numerico,
    sem_ultimo_pv,
    sha256_arquivo,
)

BRONZE_DIR = BASE_DIR / "data" / "bronze"
REGISTRO_PATH = BASE_DIR / "registro" / "registro_bronze.csv"
SILVER_DIR = BASE_DIR / "data" / "silver"
SILVER_PARQUET_PATH = SILVER_DIR / "silver_sisab_valor.parquet"
SILVER_CSV_PATH = SILVER_DIR / "silver_sisab_valor.csv"
RELATORIO_E2_PATH = SILVER_DIR / "relatorio_e2_silver.json"

PADRAO_CODIGO_PARENTE = re.compile(r"\((?P<codigo>[A-Z]\d{2}(?:\.?\d)?)\)", re.IGNORECASE)
PADRAO_CODIGO_INICIO = re.compile(
    r"^(?:cid|ciap)?\s*[-:]?\s*(?P<codigo>[A-Z]\d{2}(?:\.?\d)?)\b", re.IGNORECASE
)
RE_COMPETENCIA = re.compile(r"\b([A-Z]{3})\s*/\s*(\d{4})\b", re.IGNORECASE)

COLUNAS_SILVER = [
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


class ErroArquivo(ValueError):
    """Arquivo da bronze fora do formato esperado pelo SISAB."""


def _esquema_pyarrow():
    import pyarrow as pa

    return pa.schema(
        [
            ("id_consulta", pa.string()),
            ("arquivo", pa.string()),
            ("relatorio", pa.string()),
            ("tema", pa.string()),
            ("tipo_coluna", pa.string()),
            ("filtros", pa.string()),
            ("nivel", pa.string()),
            ("mun", pa.string()),
            ("uf", pa.string()),
            ("ano", pa.int16()),
            ("mes", pa.int8()),
            ("quadrimestre", pa.string()),
            ("competencia", pa.string()),
            ("medida", pa.string()),
            ("valor", pa.int64()),
            ("data_geracao", pa.string()),
        ]
    )


def montar_string_filtros_registro(reg: dict[str, str]) -> str:
    # serializa os filtros aplicados na consulta registrados no inventario oficial
    pares = [
        ("tipo_producao", reg.get("tipo_producao", "")),
        ("condicao_avaliada", reg.get("condicao_avaliada", "")),
        ("cid_ciap", reg.get("cid_ciap", "")),
        ("sexo", reg.get("filtro_sexo", "")),
        ("faixa_etaria", reg.get("filtro_faixa_etaria", "")),
        ("tipo_equipe", reg.get("filtro_tipo_equipe", "")),
        ("local_atendimento", reg.get("filtro_local_atendimento", "")),
        ("outros", reg.get("outros_filtros", "")),
    ]
    return " | ".join(f"{chave}={valor}" for chave, valor in pares if valor)


def extrair_filtros_cabecalho(linhas_cabecalho: list[str]) -> str:
    # extrai a descricao textual de filtros diretamente do cabecalho do CSV do SISAB
    itens = [
        linha.strip().strip('"').rstrip(".")
        for linha in linhas_cabecalho[3:]
        if linha.strip() and ":" in linha
    ]
    return " | ".join(itens)


def detectar_tipo_coluna(filtros_cabecalho: str, reg: dict[str, str] | None = None) -> str:
    # identifica se as colunas de medida representam codigos CIAP/CID ou Condicoes Avaliadas
    if "ciap/cid:" in filtros_cabecalho.lower():
        return "cid"
    if reg:
        coluna_reg = normalizar_texto(reg.get("coluna", ""))
        if "condicao" in coluna_reg:
            return "condicao"
        if "cid" in coluna_reg or "ciap" in coluna_reg:
            return "cid"
    return "condicao"


def extrair_nome_medida(coluna_bruta: str, tipo_coluna: str = "cid") -> str:
    # CID: extrai apenas o codigo (ex.: 'CID (A50) Sifilis...' -> 'A50')
    # Condicao: preserva o rotulo limpo da condicao avaliada (ex.: 'Pre-natal')
    limpa = " ".join(coluna_bruta.strip().split())
    if tipo_coluna == "condicao":
        return limpa

    match_par = PADRAO_CODIGO_PARENTE.search(limpa)
    if match_par:
        return match_par.group("codigo").replace(".", "").upper()

    match_ini = PADRAO_CODIGO_INICIO.match(limpa)
    if match_ini:
        return match_ini.group("codigo").replace(".", "").upper()

    raise ErroArquivo(f"coluna de CID sem codigo reconhecivel: {coluna_bruta!r}")


def extrair_competencia_unica(linhas_cabecalho: list[str], nome_arquivo: str) -> tuple[int, int]:
    # exige exatamente 1 competencia mensal no cabecalho do CSV
    comp_linha = None
    for linha in linhas_cabecalho:
        if normalizar_texto(linha).startswith("competencia:"):
            comp_linha = linha
            break
    if comp_linha is None:
        raise ErroArquivo(f"{nome_arquivo}: sem linha 'Competência:' no cabecalho")

    comps = RE_COMPETENCIA.findall(comp_linha)
    if len(comps) != 1:
        raise ErroArquivo(
            f"{nome_arquivo}: esperada exatamente 1 competencia, encontradas {len(comps)}"
        )

    mes_sigla, ano_str = comps[0]
    mes = MESES_PT.get(mes_sigla.lower())
    if mes is None:
        raise ErroArquivo(f"{nome_arquivo}: sigla de mes desconhecida {mes_sigla!r}")
    return int(ano_str), mes


def carregar_registro(caminho_registro: Path) -> dict[str, dict[str, str]]:
    if not caminho_registro.exists():
        raise FileNotFoundError(f"arquivo de registro nao encontrado: {caminho_registro}")

    registros: dict[str, dict[str, str]] = {}
    with caminho_registro.open("r", encoding="utf-8-sig", newline="") as arquivo:
        for linha in csv.DictReader(arquivo):
            id_consulta = (linha.get("id_consulta") or "").strip()
            if id_consulta:
                registros[id_consulta] = {k: (v or "").strip() for k, v in linha.items()}
    return registros


def processar_arquivo_bronze(
    caminho: Path,
    reg: dict[str, str] | None = None,
    manter_zeros: bool = False,
) -> tuple[list[dict[str, object]], dict[str, object]]:
    """Remove cabecalho/rodape de um CSV bruto do SISAB e converte para formato longo."""
    nome = caminho.name
    match_lote = PADRAO_ARQUIVO_LOTE.match(nome)

    try:
        tema_nome, id_nome = info_do_nome(nome)
    except ValueError as exc:
        raise ErroArquivo(str(exc)) from exc

    linhas = caminho.read_bytes().decode("latin-1", errors="replace").splitlines()

    idx_cabecalho = None
    for idx, linha in enumerate(linhas):
        if ";" not in linha:
            continue
        colunas_norm = [normalizar_texto(c) for c in sem_ultimo_pv(linha).split(";")]
        if "ibge" in colunas_norm and ("municipio" in colunas_norm or "uf" in colunas_norm):
            idx_cabecalho = idx
            break

    if idx_cabecalho is None:
        raise ErroArquivo(f"{nome}: cabecalho tabular 'Uf;Ibge;Municipio;' nao encontrado")

    ano, mes = extrair_competencia_unica(linhas[:idx_cabecalho], nome)
    if match_lote:
        comp_raw = match_lote.group("competencia")
        if (int(comp_raw[:4]), int(comp_raw[4:6])) != (ano, mes):
            raise ErroArquivo(
                f"{nome}: competencia divergente entre nome ({comp_raw}) e cabecalho ({ano:04d}{mes:02d})"
            )

    # exige rodape oficial com data de geracao (detecta arquivos cortados)
    data_geracao = ""
    for linha in linhas[idx_cabecalho + 1 :]:
        if normalizar_texto(linha).startswith("dado gerado em:"):
            data_geracao = linha.split(":", 1)[1].strip(" ;")
            break
    if not data_geracao:
        raise ErroArquivo(f"{nome}: sem rodape 'Dado gerado em:' (arquivo possivelmente cortado)")

    filtros_cab = extrair_filtros_cabecalho(linhas[:idx_cabecalho])
    tipo_coluna = detectar_tipo_coluna(filtros_cab, reg)

    cabecalho_raw = sem_ultimo_pv(linhas[idx_cabecalho]).split(";")
    colunas_norm = [normalizar_texto(c) for c in cabecalho_raw]
    idx_uf = colunas_norm.index("uf") if "uf" in colunas_norm else None
    idx_ibge = colunas_norm.index("ibge") if "ibge" in colunas_norm else None
    idx_mun_nome = colunas_norm.index("municipio") if "municipio" in colunas_norm else None

    if idx_ibge is None:
        raise ErroArquivo(f"{nome}: coluna IBGE ausente no cabecalho")

    num_colunas_esperado = len(cabecalho_raw)
    indices_fixos = {i for i in (idx_uf, idx_ibge, idx_mun_nome) if i is not None}
    indices_medidas: list[tuple[int, str]] = []
    indice_total: tuple[int, str] | None = None

    for idx_col, nome_col in enumerate(cabecalho_raw):
        if idx_col in indices_fixos:
            continue
        col_limpa = nome_col.strip()
        if not col_limpa:
            continue
        if normalizar_texto(col_limpa) == "total":
            indice_total = (idx_col, "TOTAL")
            continue
        indices_medidas.append((idx_col, extrair_nome_medida(col_limpa, tipo_coluna=tipo_coluna)))

    if not indices_medidas and indice_total is not None:
        indices_medidas.append(indice_total)
    if not indices_medidas:
        raise ErroArquivo(f"{nome}: nenhuma coluna de medida encontrada")

    filtros_str = montar_string_filtros_registro(reg) if reg else filtros_cab
    nivel_norm = normalizar_texto(reg.get("nivel_geografico", "municipio")) if reg else "municipio"
    relatorio = (reg.get("relatorio") or "Saúde/Produção") if reg else "Saúde/Produção"
    tema = (reg.get("tema") or tema_nome) if reg else tema_nome
    id_consulta = (reg.get("id_consulta") or id_nome) if reg else id_nome
    quadrimestre = calcular_quadrimestre(mes)
    competencia = f"{ano:04d}{mes:02d}"

    registros_longos: list[dict[str, object]] = []
    linhas_dados_lidas = 0
    zeros_ignorados = 0
    valores_invalidos = 0

    for linha in linhas[idx_cabecalho + 1 :]:
        stripada = linha.strip()
        if not stripada:
            continue

        norm = normalizar_texto(stripada)
        if norm.startswith("fonte:") or norm.startswith("dado gerado em:"):
            break

        campos = [c.strip() for c in sem_ultimo_pv(linha).split(";")]
        if not campos:
            continue
        if normalizar_texto(campos[0]).startswith("total"):
            continue

        # valida estrutura tabular exata para qualquer linha de dados municipal
        if idx_ibge < len(campos):
            ibge_candidato = campos[idx_ibge]
            if not (ibge_candidato.isdigit() and len(ibge_candidato) in (6, 7)):
                continue
        else:
            continue

        if len(campos) != num_colunas_esperado:
            raise ErroArquivo(
                f"{nome}: linha com {len(campos)} campos, esperado {num_colunas_esperado} ({stripada[:80]})"
            )

        mun = ibge_candidato[:6]
        uf = campos[idx_uf].upper() if idx_uf is not None else ""
        linhas_dados_lidas += 1

        for idx_col, medida in indices_medidas:
            bruto = campos[idx_col]
            if bruto == "" or bruto in {"-", "--"}:
                valor_int = 0
            else:
                parsed = parsear_valor_numerico(bruto)
                if parsed is None:
                    valores_invalidos += 1
                    raise ErroArquivo(f"{nome}: valor nao numerico {bruto!r} na medida {medida!r}")
                if not isinstance(parsed, int):
                    raise ErroArquivo(f"{nome}: valor decimal inesperado {bruto!r} na medida {medida!r}")
                valor_int = parsed

            if valor_int == 0 and not manter_zeros:
                zeros_ignorados += 1
                continue

            registros_longos.append(
                {
                    "id_consulta": id_consulta,
                    "arquivo": nome,
                    "relatorio": relatorio,
                    "tema": tema,
                    "tipo_coluna": tipo_coluna,
                    "filtros": filtros_str,
                    "nivel": nivel_norm,
                    "mun": mun,
                    "uf": uf,
                    "ano": ano,
                    "mes": mes,
                    "quadrimestre": quadrimestre,
                    "competencia": competencia,
                    "medida": medida,
                    "valor": valor_int,
                    "data_geracao": data_geracao,
                }
            )

    metricas = {
        "linhas_dados_lidas": linhas_dados_lidas,
        "linhas_silver_geradas": len(registros_longos),
        "zeros_ignorados": zeros_ignorados,
        "valores_invalidos": valores_invalidos,
        "medidas": [m for _, m in indices_medidas],
        "tipo_coluna": tipo_coluna,
        "id_consulta": id_consulta,
        "tema": tema,
        "ano": ano,
        "mes": mes,
        "quadrimestre": quadrimestre,
        "competencia": competencia,
        "data_geracao": data_geracao,
    }
    return registros_longos, metricas


def _linhas_para_tabela_arrow(linhas: list[dict[str, object]], esquema):
    import pyarrow as pa

    if not linhas:
        return pa.table({nome: [] for nome in esquema.names}, schema=esquema)
    cols = {nome: [linha[nome] for linha in linhas] for nome in esquema.names}
    return pa.table(cols, schema=esquema)


def padronizar_bronze_para_silver(
    bronze_dir: Path,
    registro_path: Path | None,
    silver_parquet_path: Path,
    relatorio_path: Path,
    manter_zeros: bool = False,
    gerar_csv: bool = False,
    silver_csv_path: Path | None = None,
    usar_registro: bool = True,
) -> int:
    """Percorre a bronze e gera silver_sisab_valor.parquet em streaming (com CSV opcional)."""
    import pyarrow.parquet as pq

    registros: dict[str, dict[str, str]] = {}
    if usar_registro:
        if registro_path is None:
            print("[erro] caminho do registro nao informado")
            return 1
        registros = carregar_registro(registro_path)

    arquivos_csv = sorted(bronze_dir.rglob("*.csv"))
    if not arquivos_csv:
        print(f"[erro] nenhum arquivo csv encontrado em {bronze_dir}")
        return 1

    silver_parquet_path.parent.mkdir(parents=True, exist_ok=True)
    relatorio_path.parent.mkdir(parents=True, exist_ok=True)

    caminho_csv = silver_csv_path or silver_parquet_path.with_suffix(".csv")
    esquema = _esquema_pyarrow()

    total_arquivos = 0
    total_linhas_bronze = 0
    total_linhas_silver = 0
    total_zeros_ignorados = 0
    total_valores_invalidos = 0
    resumo_por_tema: dict[str, dict[str, object]] = {}
    erros: list[str] = []

    arquivo_csv_handle = None
    escritor_csv = None
    try:
        if gerar_csv:
            caminho_csv.parent.mkdir(parents=True, exist_ok=True)
            arquivo_csv_handle = caminho_csv.open("w", encoding="utf-8", newline="")
            escritor_csv = csv.DictWriter(arquivo_csv_handle, fieldnames=COLUNAS_SILVER)
            escritor_csv.writeheader()

        with pq.ParquetWriter(silver_parquet_path, esquema, compression="zstd") as writer_pq:
            for caminho in arquivos_csv:
                reg: dict[str, str] | None = None
                if usar_registro:
                    match_sufixo = PADRAO_ID_SUFIXO.search(caminho.name)
                    if not match_sufixo:
                        erros.append(
                            f"arquivo sem id_consulta no nome: {formatar_caminho(caminho, BASE_DIR)}"
                        )
                        continue
                    id_consulta = match_sufixo.group("id_consulta")
                    if id_consulta not in registros:
                        erros.append(
                            f"id_consulta {id_consulta} nao encontrado no registro: "
                            f"{formatar_caminho(caminho, BASE_DIR)}"
                        )
                        continue
                    reg = registros[id_consulta]

                try:
                    linhas_longas, metricas = processar_arquivo_bronze(
                        caminho=caminho,
                        reg=reg,
                        manter_zeros=manter_zeros,
                    )
                except ErroArquivo as exc:
                    erros.append(str(exc))
                    continue

                if linhas_longas:
                    writer_pq.write_table(_linhas_para_tabela_arrow(linhas_longas, esquema))
                    if escritor_csv is not None:
                        escritor_csv.writerows(linhas_longas)

                total_arquivos += 1
                total_linhas_bronze += int(metricas["linhas_dados_lidas"])
                total_linhas_silver += int(metricas["linhas_silver_geradas"])
                total_zeros_ignorados += int(metricas["zeros_ignorados"])
                total_valores_invalidos += int(metricas["valores_invalidos"])

                tema = str(metricas["tema"])
                id_c = str(metricas["id_consulta"])
                tipo_col = str(metricas["tipo_coluna"])
                stats = resumo_por_tema.setdefault(
                    tema,
                    {
                        "id_consulta": id_c,
                        "tipo_coluna": tipo_col,
                        "arquivos_processados": 0,
                        "linhas_bronze": 0,
                        "linhas_silver": 0,
                        "soma_valor": 0,
                        "medidas_unicas": set(),
                        "municipios_unicos": set(),
                        "ufs_unicas": set(),
                    },
                )
                stats["arquivos_processados"] = int(stats["arquivos_processados"]) + 1
                stats["linhas_bronze"] = int(stats["linhas_bronze"]) + int(
                    metricas["linhas_dados_lidas"]
                )
                stats["linhas_silver"] = int(stats["linhas_silver"]) + int(
                    metricas["linhas_silver_geradas"]
                )
                stats["soma_valor"] = stats["soma_valor"] + sum(
                    int(linha["valor"]) for linha in linhas_longas
                )
                stats["medidas_unicas"].update(str(linha["medida"]) for linha in linhas_longas)
                stats["municipios_unicos"].update(str(linha["mun"]) for linha in linhas_longas)
                stats["ufs_unicas"].update(
                    str(linha["uf"]) for linha in linhas_longas if linha["uf"]
                )
    finally:
        if arquivo_csv_handle is not None:
            arquivo_csv_handle.close()

    csv_gerado = formatar_caminho(caminho_csv, BASE_DIR) if (gerar_csv and not erros) else None

    resumo_temas_json = []
    for tema, stats in sorted(resumo_por_tema.items()):
        resumo_temas_json.append(
            {
                "tema": tema,
                "id_consulta": stats["id_consulta"],
                "tipo_coluna": stats["tipo_coluna"],
                "arquivos_processados": stats["arquivos_processados"],
                "linhas_bronze": stats["linhas_bronze"],
                "linhas_silver": stats["linhas_silver"],
                "soma_valor": stats["soma_valor"],
                "municipios_unicos": len(stats["municipios_unicos"]),
                "ufs_unicas": len(stats["ufs_unicas"]),
                "medidas": sorted(stats["medidas_unicas"]),
            }
        )

    relatorio = {
        "etapa": "E2_padronizar_silver",
        "gerado_em_utc": datetime.now(timezone.utc).isoformat(),
        "status": "aprovado" if not erros else "reprovado",
        "parametros": {
            "manter_zeros": manter_zeros,
            "usar_registro": usar_registro,
            "saida_parquet": formatar_caminho(silver_parquet_path, BASE_DIR),
            "sha256_parquet": (
                sha256_arquivo(silver_parquet_path) if silver_parquet_path.exists() else None
            ),
            "saida_csv": csv_gerado,
        },
        "totais": {
            "arquivos_processados": total_arquivos,
            "linhas_bronze_lidas": total_linhas_bronze,
            "linhas_silver_geradas": total_linhas_silver,
            "zeros_ignorados": total_zeros_ignorados,
            "valores_invalidos": total_valores_invalidos,
            "erros": len(erros),
        },
        "temas": resumo_temas_json,
        "erros": erros,
    }
    with relatorio_path.open("w", encoding="utf-8") as arquivo:
        json.dump(relatorio, arquivo, ensure_ascii=False, indent=2)

    print("padronizacao e2 (bronze -> silver_sisab_valor.parquet):")
    print(f"  arquivos processados : {total_arquivos}")
    print(f"  linhas bronze lidas  : {total_linhas_bronze}")
    print(f"  linhas silver geradas: {total_linhas_silver}")
    print(f"  zeros ignorados      : {total_zeros_ignorados}")
    print(f"  valores invalidos    : {total_valores_invalidos}")
    print()
    print("resumo por tema:")
    for item in resumo_temas_json:
        medidas_preview = ",".join(item["medidas"][:6])
        if len(item["medidas"]) > 6:
            medidas_preview += f",... (+{len(item['medidas']) - 6})"
        print(
            f"  {item['id_consulta']} ({item['tema']:<8} | {item['tipo_coluna']:<8}) | "
            f"csvs={item['arquivos_processados']:>3} | "
            f"silver={item['linhas_silver']:>7} | "
            f"atendimentos={item['soma_valor']:>8} | "
            f"muns={item['municipios_unicos']:>4} | "
            f"medidas={medidas_preview}"
        )

    if erros:
        print("\nerros encontrados:")
        for erro in erros:
            print(f"  [erro] {erro}")
        return 1

    print(f"\nsilver salva em   : {formatar_caminho(silver_parquet_path, BASE_DIR)}")
    if csv_gerado:
        print(f"csv opcional em   : {csv_gerado}")
    print(f"relatorio salvo em: {formatar_caminho(relatorio_path, BASE_DIR)}")
    print("status e2: aprovado")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="etapa e2: padroniza csvs da bronze para silver_sisab_valor.parquet (formato longo)."
    )
    parser.add_argument("--bronze-dir", type=Path, default=BRONZE_DIR)
    parser.add_argument("--registro", type=Path, default=REGISTRO_PATH)
    parser.add_argument(
        "--sem-registro",
        action="store_true",
        help="permite rodar a e2 lendo metadados direto dos csvs sem validar contra registro_bronze.csv",
    )
    parser.add_argument("--saida-parquet", type=Path, default=SILVER_PARQUET_PATH)
    parser.add_argument("--saida-csv", type=Path, default=SILVER_CSV_PATH)
    parser.add_argument("--saida-relatorio", type=Path, default=RELATORIO_E2_PATH)
    parser.add_argument(
        "--manter-zeros",
        action="store_true",
        help="mantem celulas com valor zero na tabela longa",
    )
    parser.add_argument(
        "--csv",
        action="store_true",
        help="gera copia adicional em formato csv ao lado do parquet",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    return padronizar_bronze_para_silver(
        bronze_dir=args.bronze_dir,
        registro_path=args.registro,
        silver_parquet_path=args.saida_parquet,
        relatorio_path=args.saida_relatorio,
        manter_zeros=args.manter_zeros,
        gerar_csv=args.csv,
        silver_csv_path=args.saida_csv,
        usar_registro=not args.sem_registro,
    )


if __name__ == "__main__":
    sys.exit(main())

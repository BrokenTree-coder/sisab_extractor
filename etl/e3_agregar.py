from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from etl.comum import (
    chave_indicador_gold,
    formatar_caminho,
    iterar_tabela,
    ler_colunas_tabela,
    parsear_numero_estrito,
    sha256_arquivo,
)

SILVER_PARQUET_PATH = BASE_DIR / "data" / "silver" / "silver_sisab_valor.parquet"
GOLD_DIR = BASE_DIR / "data" / "gold"
GOLD_MUN_PARQUET_PATH = GOLD_DIR / "gold_sisab_municipio_ano.parquet"
GOLD_UF_PARQUET_PATH = GOLD_DIR / "gold_sisab_uf_ano.parquet"
RELATORIO_E3_PATH = GOLD_DIR / "relatorio_e3_gold.json"

COLUNAS_OBRIGATORIAS_SILVER = [
    "id_consulta",
    "tema",
    "mun",
    "uf",
    "ano",
    "mes",
    "quadrimestre",
    "medida",
    "valor",
]


def formatar_numero(valor: int | float) -> int | float:
    if isinstance(valor, float) and valor.is_integer():
        return int(valor)
    return valor


def _gravar_gold_parquet(
    caminho: Path,
    chaves_fixas: list[str],
    colunas_indicadores: list[str],
    registros: list[dict[str, object]],
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    campos = []
    for col in chaves_fixas:
        if col == "ano":
            campos.append((col, pa.int16()))
        else:
            campos.append((col, pa.string()))

    for col in colunas_indicadores:
        tem_float = any(isinstance(r[col], float) for r in registros)
        campos.append((col, pa.float64() if tem_float else pa.int64()))

    esquema = pa.schema(campos)
    dados = {col: [r[col] for r in registros] for col in chaves_fixas + colunas_indicadores}
    tabela = pa.table(dados, schema=esquema)
    pq.write_table(tabela, caminho, compression="zstd")


def _gravar_gold_csv(
    caminho: Path,
    colunas: list[str],
    registros: list[dict[str, object]],
) -> None:
    with caminho.open("w", encoding="utf-8", newline="") as saida:
        escritor = csv.DictWriter(saida, fieldnames=colunas)
        escritor.writeheader()
        escritor.writerows(registros)


def agregar_silver_para_gold(
    silver_path: Path,
    gold_mun_path: Path,
    gold_uf_path: Path,
    relatorio_path: Path,
    prefixo_indicador: str = "",
    gerar_csv: bool = False,
) -> int:
    """Agrega a silver longa (Parquet ou CSV) em paineis anuais largos por municipio e UF.

    Modulos tipo 'cid' agregam subcodigos por tema (ex.: sifc soma A50..A509).
    Modulos tipo 'condicao' abrem uma coluna por condicao avaliada (ex.: condicao_pre_natal).
    """
    if not silver_path.exists():
        print(f"[erro] arquivo silver nao encontrado: {silver_path}")
        return 1

    colunas_silver = ler_colunas_tabela(silver_path)
    faltantes = [c for c in COLUNAS_OBRIGATORIAS_SILVER if c not in colunas_silver]
    if faltantes:
        print(f"[erro] colunas obrigatorias ausentes na silver: {', '.join(faltantes)}")
        return 1

    tem_tipo_coluna = "tipo_coluna" in colunas_silver
    cols_leitura = ["tema", "mun", "uf", "ano", "medida", "valor"]
    if tem_tipo_coluna:
        cols_leitura.append("tipo_coluna")

    erros: list[str] = []
    avisos: list[str] = []

    soma_mun_ano: dict[tuple[str, str, int], dict[str, int | float]] = defaultdict(
        lambda: defaultdict(int)
    )
    soma_uf_ano: dict[tuple[str, int], dict[str, int | float]] = defaultdict(
        lambda: defaultdict(int)
    )
    totais_silver_indicador: dict[str, int | float] = defaultdict(int)
    meta_indicador: dict[str, dict[str, str]] = {}
    ufs_por_mun: dict[str, set[str]] = defaultdict(set)
    anos_encontrados: set[int] = set()
    linhas_silver_lidas = 0

    for num_linha, linha in enumerate(iterar_tabela(silver_path, colunas=cols_leitura), start=2):
        tema = str(linha.get("tema") or "").strip()
        mun = str(linha.get("mun") or "").strip()
        uf = str(linha.get("uf") or "").strip().upper()
        medida = str(linha.get("medida") or "").strip()
        tipo_coluna = str(linha.get("tipo_coluna") or "cid").strip().lower() if tem_tipo_coluna else "cid"
        ano_raw = linha.get("ano")
        valor_raw = linha.get("valor")

        if not (tema and mun and uf) or ano_raw in (None, "") or valor_raw in (None, ""):
            erros.append(f"linha {num_linha} da silver com campos obrigatorios vazios")
            continue

        try:
            ano = int(ano_raw)
            valor = parsear_numero_estrito(valor_raw)
        except ValueError:
            erros.append(
                f"linha {num_linha} da silver com ano ou valor invalido: ano={ano_raw!r}, valor={valor_raw!r}"
            )
            continue

        indicador = chave_indicador_gold(
            tema=tema,
            medida=medida,
            tipo_coluna=tipo_coluna,
            prefixo=prefixo_indicador,
        )
        if indicador not in meta_indicador:
            meta_indicador[indicador] = {
                "tema": tema,
                "tipo_coluna": tipo_coluna,
                "medida_origem": medida if tipo_coluna == "condicao" else tema,
            }

        linhas_silver_lidas += 1
        anos_encontrados.add(ano)
        ufs_por_mun[mun].add(uf)

        soma_mun_ano[(mun, uf, ano)][indicador] += valor
        soma_uf_ano[(uf, ano)][indicador] += valor
        totais_silver_indicador[indicador] += valor

    if linhas_silver_lidas == 0:
        erros.append("nenhuma linha valida lida da silver")

    for mun, ufs in sorted(ufs_por_mun.items()):
        if len(ufs) > 1:
            avisos.append(
                f"municipio {mun} aparece associado a multiplas ufs na silver: {', '.join(sorted(ufs))}"
            )

    if erros:
        for erro in erros[:20]:
            print(f"[erro] {erro}")
        if len(erros) > 20:
            print(f"[erro] ... e mais {len(erros) - 20} erro(s)")
        return 1

    colunas_indicadores = sorted(meta_indicador.keys())

    gold_mun_path.parent.mkdir(parents=True, exist_ok=True)
    gold_uf_path.parent.mkdir(parents=True, exist_ok=True)
    relatorio_path.parent.mkdir(parents=True, exist_ok=True)

    # monta gold municipal
    colunas_gold_mun = ["mun", "uf", "ano"] + colunas_indicadores
    chaves_mun_ordenadas = sorted(soma_mun_ano.keys(), key=lambda x: (x[2], x[1], x[0]))
    totais_gold_mun_ind: dict[str, int | float] = defaultdict(int)
    linhas_gold_mun: list[dict[str, object]] = []

    for mun, uf, ano in chaves_mun_ordenadas:
        valores_chave = soma_mun_ano[(mun, uf, ano)]
        registro: dict[str, object] = {"mun": mun, "uf": uf, "ano": ano}
        for ind in colunas_indicadores:
            val = formatar_numero(valores_chave.get(ind, 0))
            registro[ind] = val
            totais_gold_mun_ind[ind] += val
        linhas_gold_mun.append(registro)

    # monta gold estadual
    colunas_gold_uf = ["uf", "ano"] + colunas_indicadores
    chaves_uf_ordenadas = sorted(soma_uf_ano.keys(), key=lambda x: (x[1], x[0]))
    totais_gold_uf_ind: dict[str, int | float] = defaultdict(int)
    linhas_gold_uf: list[dict[str, object]] = []

    for uf, ano in chaves_uf_ordenadas:
        valores_chave = soma_uf_ano[(uf, ano)]
        registro = {"uf": uf, "ano": ano}
        for ind in colunas_indicadores:
            val = formatar_numero(valores_chave.get(ind, 0))
            registro[ind] = val
            totais_gold_uf_ind[ind] += val
        linhas_gold_uf.append(registro)

    # grava arquivos principais em Parquet (ou CSV se explicitamente pedido como saida principal)
    if gold_mun_path.suffix.lower() == ".parquet":
        _gravar_gold_parquet(gold_mun_path, ["mun", "uf", "ano"], colunas_indicadores, linhas_gold_mun)
    else:
        _gravar_gold_csv(gold_mun_path, colunas_gold_mun, linhas_gold_mun)

    if gold_uf_path.suffix.lower() == ".parquet":
        _gravar_gold_parquet(gold_uf_path, ["uf", "ano"], colunas_indicadores, linhas_gold_uf)
    else:
        _gravar_gold_csv(gold_uf_path, colunas_gold_uf, linhas_gold_uf)

    csvs_opcionais: dict[str, str | None] = {"gold_municipio_ano": None, "gold_uf_ano": None}
    if gerar_csv:
        if gold_mun_path.suffix.lower() == ".parquet":
            csv_mun = gold_mun_path.with_suffix(".csv")
            _gravar_gold_csv(csv_mun, colunas_gold_mun, linhas_gold_mun)
            csvs_opcionais["gold_municipio_ano"] = formatar_caminho(csv_mun, BASE_DIR)
        if gold_uf_path.suffix.lower() == ".parquet":
            csv_uf = gold_uf_path.with_suffix(".csv")
            _gravar_gold_csv(csv_uf, colunas_gold_uf, linhas_gold_uf)
            csvs_opcionais["gold_uf_ano"] = formatar_caminho(csv_uf, BASE_DIR)

    # confere conservacao exata das somas entre silver, gold municipal e gold estadual
    resumo_indicadores = []
    for ind in colunas_indicadores:
        total_s = formatar_numero(totais_silver_indicador[ind])
        total_m = formatar_numero(totais_gold_mun_ind[ind])
        total_u = formatar_numero(totais_gold_uf_ind[ind])
        if total_s != total_m or total_s != total_u:
            erros.append(
                f"divergencia de soma no indicador {ind}: silver={total_s}, gold_mun={total_m}, gold_uf={total_u}"
            )
        info = meta_indicador[ind]
        resumo_indicadores.append(
            {
                "tema": info["tema"],
                "tipo_coluna": info["tipo_coluna"],
                "medida_origem": info["medida_origem"],
                "coluna_gold": ind,
                "soma_silver": total_s,
                "soma_gold_municipio_ano": total_m,
                "soma_gold_uf_ano": total_u,
                "conciliado": (total_s == total_m == total_u),
            }
        )

    relatorio = {
        "etapa": "E3_agregar_gold",
        "gerado_em_utc": datetime.now(timezone.utc).isoformat(),
        "status": "aprovado" if not erros else "reprovado",
        "entrada": {
            "silver": formatar_caminho(silver_path, BASE_DIR),
            "linhas_silver_lidas": linhas_silver_lidas,
        },
        "saidas": {
            "gold_municipio_ano": {
                "caminho": formatar_caminho(gold_mun_path, BASE_DIR),
                "csv_opcional": csvs_opcionais["gold_municipio_ano"],
                "n_linhas": len(chaves_mun_ordenadas),
                "colunas": colunas_gold_mun,
                "sha256": sha256_arquivo(gold_mun_path),
            },
            "gold_uf_ano": {
                "caminho": formatar_caminho(gold_uf_path, BASE_DIR),
                "csv_opcional": csvs_opcionais["gold_uf_ano"],
                "n_linhas": len(chaves_uf_ordenadas),
                "colunas": colunas_gold_uf,
                "sha256": sha256_arquivo(gold_uf_path),
            },
        },
        "cobertura": {
            "ano_min": min(anos_encontrados) if anos_encontrados else None,
            "ano_max": max(anos_encontrados) if anos_encontrados else None,
            "anos_unicos": len(anos_encontrados),
            "municipios_unicos": len(ufs_por_mun),
            "ufs_unicas": len({uf for _, uf, _ in chaves_mun_ordenadas}),
        },
        "indicadores": resumo_indicadores,
        "avisos": avisos,
        "erros": erros,
    }
    with relatorio_path.open("w", encoding="utf-8") as arquivo:
        json.dump(relatorio, arquivo, ensure_ascii=False, indent=2)

    print("agregacao e3 (silver -> gold):")
    print(f"  linhas silver lidas      : {linhas_silver_lidas}")
    print(
        f"  gold_sisab_municipio_ano : {len(chaves_mun_ordenadas)} linhas ({len(ufs_por_mun)} municipios unicos)"
    )
    print(
        f"  gold_sisab_uf_ano        : {len(chaves_uf_ordenadas)} linhas ({len({uf for _, uf, _ in chaves_mun_ordenadas})} ufs unicas)"
    )
    print(
        f"  janela anual             : {min(anos_encontrados)} a {max(anos_encontrados)} ({len(anos_encontrados)} anos)"
    )
    print(f"  colunas de indicadores   : {', '.join(colunas_indicadores)}")
    print()
    print("conferencia de somas (silver == gold_mun == gold_uf):")
    for ind in resumo_indicadores:
        status_ind = "ok" if ind["conciliado"] else "divergente"
        print(
            f"  {ind['coluna_gold']:<28} | "
            f"silver={ind['soma_silver']:>8} | "
            f"mun_ano={ind['soma_gold_municipio_ano']:>8} | "
            f"uf_ano={ind['soma_gold_uf_ano']:>8} | "
            f"{status_ind}"
        )

    if avisos:
        print("\navisos:")
        for aviso in avisos:
            print(f"  [aviso] {aviso}")

    if erros:
        print("\nerros encontrados:")
        for erro in erros:
            print(f"  [erro] {erro}")
        return 1

    print(f"\ngold municipal salva em : {formatar_caminho(gold_mun_path, BASE_DIR)}")
    print(f"gold estadual salva em  : {formatar_caminho(gold_uf_path, BASE_DIR)}")
    print(f"relatorio salvo em      : {formatar_caminho(relatorio_path, BASE_DIR)}")
    print("status e3: aprovado")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="etapa e3: agrega silver_sisab_valor em gold_sisab_municipio_ano e gold_sisab_uf_ano (Parquet)."
    )
    parser.add_argument("--silver", type=Path, default=SILVER_PARQUET_PATH)
    parser.add_argument("--saida-mun", type=Path, default=GOLD_MUN_PARQUET_PATH)
    parser.add_argument("--saida-uf", type=Path, default=GOLD_UF_PARQUET_PATH)
    parser.add_argument("--saida-relatorio", type=Path, default=RELATORIO_E3_PATH)
    parser.add_argument(
        "--prefixo-indicador",
        type=str,
        default="",
        help="prefixo opcional para os nomes das colunas de indicadores na gold (ex: sisab_)",
    )
    parser.add_argument(
        "--csv",
        action="store_true",
        help="gera copias adicionais em formato csv ao lado dos parquets da gold",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    return agregar_silver_para_gold(
        silver_path=args.silver,
        gold_mun_path=args.saida_mun,
        gold_uf_path=args.saida_uf,
        relatorio_path=args.saida_relatorio,
        prefixo_indicador=args.prefixo_indicador,
        gerar_csv=args.csv,
    )


if __name__ == "__main__":
    sys.exit(main())

from __future__ import annotations

import argparse
from pathlib import Path

from src.checkpoint import CheckpointStore
from src.extratores import DefinicaoModulo, carregar_catalogos
from src.scraper import ConfigExecucao, SisabScraper

BASE_DIR = Path(__file__).resolve().parent
CATALOGOS_DIR = BASE_DIR / "config" / "catalogos"
CHECKPOINT_PATH = BASE_DIR / "data" / "checkpoint.db"
BRONZE_DIR = BASE_DIR / "data" / "bronze"


def gerar_competencias(inicio_ym: str, fim_ym: str) -> list[str]:
    ano_ini, mes_ini = map(int, inicio_ym.split("-"))
    ano_fim, mes_fim = map(int, fim_ym.split("-"))

    if (ano_ini, mes_ini) > (ano_fim, mes_fim):
        raise ValueError(f"periodo invalido: inicio {inicio_ym} maior que fim {fim_ym}")

    resultado: list[str] = []
    ano, mes = ano_ini, mes_ini
    while (ano, mes) <= (ano_fim, mes_fim):
        resultado.append(f"{ano:04d}-{mes:02d}")
        mes += 1
        if mes > 12:
            mes = 1
            ano += 1
    return resultado


def exibir_status(checkpoint: CheckpointStore, modulo: str | None) -> None:
    alvo = None if modulo == "todos" else modulo
    linhas = checkpoint.resumo(alvo)
    if not linhas:
        print("nenhum registro encontrado no checkpoint.")
        return

    print("resumo do checkpoint:")
    for item in linhas:
        print(f"  {item['modulo']:<12} | {item['status']:<10} | {item['qtd']}")


def exibir_modulos(definicoes: dict[str, DefinicaoModulo]) -> None:
    print("modulos disponiveis nos catalogos:")
    for nome, d in definicoes.items():
        origem = d.catalogo_origem.name
        periodo = f"{d.periodo['inicio']}..{d.periodo['fim']}"
        print(
            f"  {nome:<12} | tipo={d.tipo:<10} | lote={d.prefixo_lote}xxxx | "
            f"periodo={periodo} | catalogo={origem}"
        )


def main() -> None:
    # pre-parser para permitir --catalogo antes de validar escolhas de --modulo
    pre_parser = argparse.ArgumentParser(add_help=False)
    pre_parser.add_argument("--catalogo", type=Path, default=None)
    pre_args, _ = pre_parser.parse_known_args()

    definicoes = carregar_catalogos(CATALOGOS_DIR, catalogo_unico=pre_args.catalogo)
    modulos_validos = list(definicoes.keys())

    parser = argparse.ArgumentParser(
        description="extrator automatizado do sisab com estrategias modulares por tipo de consulta"
    )
    parser.add_argument(
        "--catalogo",
        type=Path,
        default=None,
        help="caminho opcional para um catalogo json especifico (padrao: todos em config/catalogos/)",
    )
    parser.add_argument(
        "--modulo",
        default="todos",
        choices=modulos_validos + ["todos"],
        help="modulo a executar (ou 'todos' do catalogo selecionado)",
    )
    parser.add_argument(
        "--prefixo-lote",
        type=str,
        default=None,
        help="letra de prefixo do codigo de lote (ex.: J, L). Padrao: valor definido no catalogo",
    )
    parser.add_argument(
        "--inicio",
        default=None,
        help="sobrescreve a competencia inicial no formato aaaa-mm",
    )
    parser.add_argument(
        "--fim",
        default=None,
        help="sobrescreve a competencia final no formato aaaa-mm",
    )
    parser.add_argument(
        "--limite",
        type=int,
        default=None,
        help="limita a quantidade de competencias pendentes executadas neste teste",
    )
    parser.add_argument(
        "--timeout-download",
        type=int,
        default=60,
        help="tempo maximo em segundos aguardando inicio do download antes de erro (204 encerra como no_data)",
    )
    parser.add_argument(
        "--headed",
        action="store_true",
        help="abre o navegador visivel para inspecao",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="exibe apenas o resumo atual do checkpoint e encerra",
    )
    parser.add_argument(
        "--listar-modulos",
        action="store_true",
        help="lista todos os modulos descobertos nos catalogos e encerra",
    )

    args = parser.parse_args()

    if args.listar_modulos:
        exibir_modulos(definicoes)
        return

    checkpoint = CheckpointStore(CHECKPOINT_PATH)

    if args.status:
        exibir_status(checkpoint, args.modulo)
        return

    modulos_alvo = modulos_validos if args.modulo == "todos" else [args.modulo]

    exec_cfg = ConfigExecucao(
        headless=not args.headed,
        timeout_download_ms=args.timeout_download * 1000,
    )
    scraper = SisabScraper(
        portal_cfg=None,
        pasta_bronze=BRONZE_DIR,
        checkpoint=checkpoint,
        exec_cfg=exec_cfg,
    )

    for modulo in modulos_alvo:
        d = definicoes[modulo]
        inicio = args.inicio or d.periodo["inicio"]
        fim = args.fim or d.periodo["fim"]
        competencias = gerar_competencias(inicio, fim)
        prefixo = args.prefixo_lote or d.prefixo_lote

        scraper.executar_modulo(
            modulo=modulo,
            competencias=competencias,
            modulo_cfg=d.cfg,
            portal_cfg=d.portal,
            prefixo_lote=prefixo,
            limite=args.limite,
        )

    exibir_status(checkpoint, args.modulo)


if __name__ == "__main__":
    main()

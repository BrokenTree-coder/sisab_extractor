from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq
import pytest

from etl import e2_padronizar as e2
from etl.comum import calcular_quadrimestre

CAB = (
    "Secretaria de Atenção Primária à Saúde - SAPS/MS \n"
    "Dados sujeitos à alteração \n"
    "---Descrição dos Filtros Utilizados---\n"
)
ROD = (
    "\n\nFonte: Sistema de Informação em Saúde para a Atenção Básica - SISAB;\n"
    "Dado gerado em: 26 de Novembro de 2026 - 06:56h\n"
)


def escrever(tmp_path: Path, nome: str, corpo: str) -> Path:
    p = tmp_path / nome
    p.write_bytes((CAB + corpo + ROD).encode("latin-1"))
    return p


@pytest.fixture
def arq_condicao(tmp_path: Path) -> Path:
    return escrever(
        tmp_path,
        "SISAB_atendind_condicao_municipio_BR_202405_202405_L0099.csv",
        "Competência: MAI/2024.\n"
        "Tipo de Produção: Atendimento Individual.\n"
        '"Probl/ Condição Avaliada: Pré-natal, Puerpério (até 42 dias)."\n\n\n'
        "Uf;Ibge;Municipio;Pré-natal;Puerpério (até 42 dias);\n"
        "RN;240810;NATAL;1.563;20;\n"
        "RN;240800;MOSSORÓ;0;;\n",
    )


@pytest.fixture
def arq_cid(tmp_path: Path) -> Path:
    return escrever(
        tmp_path,
        "SISAB_sifc_202408_J0006.csv",
        "Competência: AGO/2024.\n"
        "Tipo de Produção: Atendimento Individual.\n"
        '"CIAP/CID: CID (A50) Sífilis Congênita, CID (A500) Sífilis Congênita Precoce."\n\n\n'
        "Uf;Ibge;Municipio;CID (A50) Sífilis Congênita;CID (A500) Sífilis Congênita P;\n"
        "SP;355030;SÃO PAULO;12;1;\n",
    )


def test_condicao_longo_e_milhar_mantendo_zeros(arq_condicao: Path) -> None:
    linhas, meta = e2.processar_arquivo_bronze(arq_condicao, reg=None, manter_zeros=True)
    assert meta["tipo_coluna"] == "condicao"
    assert meta["tema"] == "condicao"
    assert meta["id_consulta"] == "L0099"
    assert (meta["ano"], meta["mes"], meta["quadrimestre"], meta["competencia"]) == (
        2024,
        5,
        "Q2",
        "202405",
    )
    pares = {(l["uf"], l["mun"], l["medida"], l["valor"]) for l in linhas}
    assert ("RN", "240810", "Pré-natal", 1563) in pares  # ponto de milhar
    assert ("RN", "240800", "Puerpério (até 42 dias)", 0) in pares  # celula vazia = 0
    assert len(linhas) == 4  # 2 municipios x 2 medidas, sem rodape


def test_condicao_descarta_zeros_por_padrao(arq_condicao: Path) -> None:
    linhas, meta = e2.processar_arquivo_bronze(arq_condicao, reg=None, manter_zeros=False)
    assert len(linhas) == 2
    assert meta["zeros_ignorados"] == 2
    assert all(int(l["valor"]) > 0 for l in linhas)


def test_cid_codigo_como_medida(arq_cid: Path) -> None:
    linhas, meta = e2.processar_arquivo_bronze(arq_cid, reg=None, manter_zeros=False)
    assert meta["tipo_coluna"] == "cid"
    assert meta["tema"] == "sifc"
    assert meta["id_consulta"] == "J0006"
    assert sorted(str(l["medida"]) for l in linhas) == ["A50", "A500"]
    assert meta["quadrimestre"] == "Q2"
    assert linhas[0]["data_geracao"] == "26 de Novembro de 2026 - 06:56h"


def test_quadrimestres_padrao_q() -> None:
    assert [calcular_quadrimestre(m) for m in (1, 4, 5, 8, 9, 12)] == [
        "Q1",
        "Q1",
        "Q2",
        "Q2",
        "Q3",
        "Q3",
    ]


def test_mais_de_uma_competencia_falha(tmp_path: Path) -> None:
    p = escrever(
        tmp_path,
        "SISAB_sifc_202401_J0001.csv",
        "Competência: FEV/2024, JAN/2024.\n\nUf;Ibge;Municipio;CID (A50) X;\nSP;355030;SP;1;\n",
    )
    with pytest.raises(e2.ErroArquivo, match="exatamente 1 competencia"):
        e2.processar_arquivo_bronze(p, reg=None)


def test_arquivo_sem_rodape_falha(tmp_path: Path) -> None:
    p = tmp_path / "SISAB_sifc_202401_J0001.csv"
    p.write_bytes(
        (CAB + "Competência: JAN/2024.\n\nUf;Ibge;Municipio;CID (A50) X;\nSP;355030;SP;1;\n").encode(
            "latin-1"
        )
    )
    with pytest.raises(e2.ErroArquivo, match="rodape"):
        e2.processar_arquivo_bronze(p, reg=None)


def test_linha_com_campos_a_mais_falha(tmp_path: Path) -> None:
    p = escrever(
        tmp_path,
        "SISAB_sifc_202401_J0001.csv",
        "Competência: JAN/2024.\n\nUf;Ibge;Municipio;CID (A50) X;\nSP;355030;SP;1;2;\n",
    )
    with pytest.raises(e2.ErroArquivo, match="campos"):
        e2.processar_arquivo_bronze(p, reg=None)


def test_padronizar_gera_parquet_e_csv_opcional(
    tmp_path: Path, arq_condicao: Path, arq_cid: Path
) -> None:
    saida_pq = tmp_path / "silver" / "silver_sisab_valor.parquet"
    saida_csv = tmp_path / "silver" / "silver_sisab_valor.csv"
    rel = tmp_path / "silver" / "relatorio_e2.json"

    rc = e2.padronizar_bronze_para_silver(
        bronze_dir=tmp_path,
        registro_path=None,
        silver_parquet_path=saida_pq,
        relatorio_path=rel,
        manter_zeros=True,
        gerar_csv=True,
        silver_csv_path=saida_csv,
        usar_registro=False,
    )
    assert rc == 0
    assert saida_pq.exists()
    assert saida_csv.exists()
    assert rel.exists()

    t = pq.read_table(saida_pq)
    assert t.schema.names == e2.COLUNAS_SILVER
    assert t.num_rows == 6
    assert all(len(m) == 6 for m in t.column("mun").to_pylist())
    assert set(t.column("quadrimestre").to_pylist()) == {"Q2"}
    assert set(t.column("tipo_coluna").to_pylist()) == {"cid", "condicao"}

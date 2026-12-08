from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.auditor import auditar_csv_sisab
from src.checkpoint import CheckpointStore
from src.extratores import carregar_catalogos, obter_extrator

BASE_DIR = Path(__file__).resolve().parent.parent
CATALOGOS_DIR = BASE_DIR / "config" / "catalogos"

CAB = (
    "Secretaria de Atenção Primária à Saúde - SAPS/MS \n"
    "Dados sujeitos à alteração \n"
    "---Descrição dos Filtros Utilizados---\n"
)
ROD = (
    "\n\nFonte: Sistema de Informação em Saúde para a Atenção Básica - SISAB;\n"
    "Dado gerado em: 26 de Novembro de 2026 - 06:56h\n"
)


def _escrever_csv(tmp_path: Path, nome: str, corpo: str) -> Path:
    p = tmp_path / nome
    p.write_bytes((CAB + corpo + ROD).encode("latin-1"))
    return p


def test_carregar_catalogos_reais_projeto() -> None:
    definicoes = carregar_catalogos(CATALOGOS_DIR)
    assert set(definicoes.keys()) == {"sifg", "hepa", "sifc", "src", "tetn", "toxc", "condicao"}
    assert definicoes["sifg"].tipo == "cid"
    assert definicoes["sifg"].prefixo_lote == "J"
    assert definicoes["condicao"].tipo == "condicao"
    assert definicoes["condicao"].prefixo_lote == "L"

    ext_cid = obter_extrator(definicoes["sifg"].portal, definicoes["sifg"].cfg)
    ext_cond = obter_extrator(definicoes["condicao"].portal, definicoes["condicao"].cfg)
    assert ext_cid.coluna_relatorio == "CID"
    assert ext_cond.coluna_relatorio == "Probl/ Condição Avaliada"


def test_carregar_catalogos_detecta_duplicidade(tmp_path: Path) -> None:
    cat = {
        "portal": {"url": "x", "linha": "l", "coluna": "c", "unidade_geografica": "brasil"},
        "periodo": {"inicio": "2024-01", "fim": "2024-02"},
        "modulos": {"dup": {"tipo": "cid", "codigos": []}},
    }
    (tmp_path / "a.json").write_text(json.dumps(cat), encoding="utf-8")
    (tmp_path / "b.json").write_text(json.dumps(cat), encoding="utf-8")

    with pytest.raises(ValueError, match="duplicado"):
        carregar_catalogos(tmp_path)


def test_auditor_cid_valido_e_divergente(tmp_path: Path) -> None:
    csv_ok = _escrever_csv(
        tmp_path,
        "cid_ok.csv",
        "Competência: AGO/2024.\n"
        '"CIAP/CID: CID (O981) Sífilis."\n\n'
        "Uf;Ibge;Municipio;CID (O981) Sífilis;\n"
        "SP;355030;SÃO PAULO;15;\n",
    )
    res_ok = auditar_csv_sisab(
        csv_ok, "2024-08", codigos_esperados=[{"sistema": "CID", "codigo": "O981"}], tipo="cid"
    )
    assert res_ok.valido
    assert res_ok.total_registros == 1
    assert res_ok.codigos_nas_colunas == ["CID:O981"]

    res_err = auditar_csv_sisab(
        csv_ok, "2024-08", codigos_esperados=[{"sistema": "CID", "codigo": "O984"}], tipo="cid"
    )
    assert not res_err.valido
    assert any("filtro cid divergente" in e for e in res_err.erros)


def test_auditor_condicao_valido_e_com_cid_indevido(tmp_path: Path) -> None:
    csv_cond = _escrever_csv(
        tmp_path,
        "cond_ok.csv",
        "Competência: MAI/2024.\n"
        '"Probl/ Condição Avaliada: Pré-natal, Puerpério (até 42 dias)."\n\n'
        "Uf;Ibge;Municipio;Pré-natal;Puerpério (até 42 dias);\n"
        "RN;240810;NATAL;1.563;20;\n"
        "RN;240800;MOSSORÓ;0;;\n",
    )
    res = auditar_csv_sisab(csv_cond, "2024-05", tipo="condicao")
    assert res.valido
    assert res.total_registros == 2
    assert res.codigos_nas_colunas == ["Pré-natal", "Puerpério (até 42 dias)"]

    csv_cid_errado = _escrever_csv(
        tmp_path,
        "cond_com_cid.csv",
        "Competência: MAI/2024.\n"
        '"CIAP/CID: CID (O981) Sífilis."\n\n'
        "Uf;Ibge;Municipio;Pré-natal;\n"
        "RN;240810;NATAL;10;\n",
    )
    res_err = auditar_csv_sisab(csv_cid_errado, "2024-05", tipo="condicao")
    assert not res_err.valido
    assert any("nao deveria ter filtro cid" in e for e in res_err.erros)


def test_checkpoint_prefixos_independentes(tmp_path: Path) -> None:
    ckpt = CheckpointStore(tmp_path / "checkpoint.db")

    assert ckpt.obter_ou_criar_lote("sifg", prefixo="J") == "J0001"
    assert ckpt.obter_ou_criar_lote("hepa", prefixo="J") == "J0002"
    # novo prefixo inicia numeracao propria sem colidir com J
    assert ckpt.obter_ou_criar_lote("condicao", prefixo="L") == "L0001"
    assert ckpt.obter_ou_criar_lote("conduta", prefixo="L") == "L0002"
    # reaproveita lote existente do mesmo modulo
    assert ckpt.obter_ou_criar_lote("sifg", prefixo="J") == "J0001"
    assert ckpt.obter_ou_criar_lote("condicao", prefixo="L") == "L0001"

    with pytest.raises(ValueError, match="prefixo"):
        ckpt.obter_ou_criar_lote("teste", prefixo="12")

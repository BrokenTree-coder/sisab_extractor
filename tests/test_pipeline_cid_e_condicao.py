from __future__ import annotations

import argparse
import csv
from pathlib import Path

import pyarrow.parquet as pq

from etl.e1_conferir_bronze import COLUNAS_OBRIGATORIAS_REGISTRO
from etl.rodar_etl import rodar_pipeline

CAB = (
    "Secretaria de Atenção Primária à Saúde - SAPS/MS \n"
    "Dados sujeitos à alteração \n"
    "---Descrição dos Filtros Utilizados---\n"
)
ROD = (
    "\n\nFonte: Sistema de Informação em Saúde para a Atenção Básica - SISAB;\n"
    "Dado gerado em: 08 de Dezembro de 2026 - 10:00h\n"
)


def _gravar_csv_bronze(caminho: Path, corpo: str) -> None:
    caminho.parent.mkdir(parents=True, exist_ok=True)
    caminho.write_bytes((CAB + corpo + ROD).encode("latin-1"))


def test_pipeline_completo_cid_e_condicao_em_parquet(tmp_path: Path) -> None:
    """Valida E1 -> E2 -> E3 -> E4 -> E5 misturando modulos CID (J) e Condicao (L)."""
    bronze = tmp_path / "data" / "bronze"
    silver = tmp_path / "data" / "silver" / "silver_sisab_valor.parquet"
    gold_dir = tmp_path / "data" / "gold"
    gold_mun = gold_dir / "gold_sisab_municipio_ano.parquet"
    gold_uf = gold_dir / "gold_sisab_uf_ano.parquet"
    registro = tmp_path / "registro" / "registro_bronze.csv"
    mun_ref = tmp_path / "referencias" / "municipios_ibge.csv"

    # CSV CID (sifc com 2 subcodigos -> deve somar ambos na coluna 'sifc' na gold)
    _gravar_csv_bronze(
        bronze / "sifc" / "SISAB_sifc_202405_J0001.csv",
        "Competência: MAI/2024.\n"
        "Tipo de Produção: Atendimento Individual.\n"
        '"CIAP/CID: CID (A50) Sífilis Congênita, CID (A500) Sífilis Congênita Precoce."\n\n'
        "Uf;Ibge;Municipio;CID (A50) Sífilis Congênita;CID (A500) Sífilis Congênita P;\n"
        "RN;240810;NATAL;10;2;\n"
        "SP;355030;SÃO PAULO;5;0;\n",
    )

    # CSV Condicao (2 condicoes distintas -> deve abrir colunas separadas na gold!)
    _gravar_csv_bronze(
        bronze / "condicao" / "SISAB_condicao_202405_L0001.csv",
        "Competência: MAI/2024.\n"
        "Tipo de Produção: Atendimento Individual.\n"
        '"Probl/ Condição Avaliada: Pré-natal, Puerpério (até 42 dias)."\n\n'
        "Uf;Ibge;Municipio;Pré-natal;Puerpério (até 42 dias);\n"
        "RN;240810;NATAL;1.563;20;\n"
        "SP;355030;SÃO PAULO;200;;\n",
    )

    # Registro oficial dos dois lotes (J0001 e L0001)
    registro.parent.mkdir(parents=True, exist_ok=True)
    with registro.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUNAS_OBRIGATORIAS_REGISTRO + ["observacoes"])
        w.writeheader()
        w.writerow(
            {
                "id_consulta": "J0001",
                "pessoa": "Jean",
                "data_hora_consulta": "2026-12-08 09:00",
                "relatorio": "Saúde/Produção",
                "url_relatorio": "https://sisab.saude.gov.br/",
                "tipo_producao": "Atendimento individual",
                "tema": "sifc",
                "condicao_avaliada": "Sifilis Congenita",
                "cid_ciap": "CID(A50); CID(A500)",
                "nivel_geografico": "Município",
                "recorte_territorial": "Brasil",
                "competencia_inicio": "2024-05",
                "competencia_fim": "2024-05",
                "linha": "Município",
                "coluna": "CID/CIAP",
                "filtro_sexo": "Nada selecionado",
                "filtro_faixa_etaria": "Nada selecionado",
                "filtro_tipo_equipe": "Nada selecionado",
                "filtro_local_atendimento": "Nada selecionado",
                "outros_filtros": "nenhum",
                "formato_exportado": "CSV",
                "nome_arquivo_agregado": "SISAB_sifc_202405_202405_J0001.csv",
                "observacoes": "teste",
            }
        )
        w.writerow(
            {
                "id_consulta": "L0001",
                "pessoa": "Leticia",
                "data_hora_consulta": "2026-12-08 09:30",
                "relatorio": "Saúde/Produção",
                "url_relatorio": "https://sisab.saude.gov.br/",
                "tipo_producao": "Atendimento individual",
                "tema": "condicao",
                "condicao_avaliada": "Todas (22 condicoes)",
                "cid_ciap": "Nada selecionado",
                "nivel_geografico": "Município",
                "recorte_territorial": "Brasil",
                "competencia_inicio": "2024-05",
                "competencia_fim": "2024-05",
                "linha": "Município",
                "coluna": "Probl/ Condição Avaliada",
                "filtro_sexo": "Nada selecionado",
                "filtro_faixa_etaria": "Nada selecionado",
                "filtro_tipo_equipe": "Nada selecionado",
                "filtro_local_atendimento": "Nada selecionado",
                "outros_filtros": "nenhum",
                "formato_exportado": "CSV",
                "nome_arquivo_agregado": "SISAB_condicao_202405_202405_L0001.csv",
                "observacoes": "teste",
            }
        )

    # Tabela de referencia IBGE minima para os 2 municipios
    mun_ref.parent.mkdir(parents=True, exist_ok=True)
    with mun_ref.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(
            f, fieldnames=["cod_ibge_6", "cod_ibge_7", "nome_municipio", "uf", "cod_uf", "regiao"]
        )
        w.writeheader()
        w.writerow(
            {
                "cod_ibge_6": "240810",
                "cod_ibge_7": "2408102",
                "nome_municipio": "Natal",
                "uf": "RN",
                "cod_uf": "24",
                "regiao": "Nordeste",
            }
        )
        w.writerow(
            {
                "cod_ibge_6": "355030",
                "cod_ibge_7": "3550308",
                "nome_municipio": "São Paulo",
                "uf": "SP",
                "cod_uf": "35",
                "regiao": "Sudeste",
            }
        )

    args = argparse.Namespace(
        etapas=None,
        continuar_em_falha=False,
        bronze_dir=bronze,
        gold_dir=gold_dir,
        registro=registro,
        checkpoint=tmp_path / "inexistente.db",
        municipios_ref=mun_ref,
        silver=silver,
        gold_mun=gold_mun,
        gold_uf=gold_uf,
        saida_manifesto_e1=tmp_path / "registro" / "manifesto_bronze.csv",
        relatorio_e1=tmp_path / "registro" / "relatorio_e1.json",
        relatorio_e2=tmp_path / "data" / "silver" / "relatorio_e2.json",
        relatorio_e3=gold_dir / "relatorio_e3.json",
        relatorio_e4=gold_dir / "relatorio_e4.json",
        saida_cobertura_v5=gold_dir / "cobertura_v5.csv",
        saida_v6=gold_dir / "comparacao_v6.csv",
        saida_mapa_csv=gold_dir / "mapa_cobertura.csv",
        saida_mapa_md=gold_dir / "mapa_cobertura.md",
        manter_zeros=False,
        prefixo_indicador="",
        csv=False,
        baixar_municipios=False,
        sem_download_ibge=True,
        base_externa=None,
        v6_tema=None,
        v6_col_uf="uf",
        v6_col_ano="ano",
        v6_col_valor="valor",
        dry_run_e1=False,
    )

    rc = rodar_pipeline(args)
    assert rc == 0

    # Verifica Gold municipal: sifc somou A50+A500, e condicao abriu 2 colunas distintas!
    t_mun = pq.read_table(gold_mun)
    assert set(t_mun.schema.names) == {
        "mun",
        "uf",
        "ano",
        "sifc",
        "condicao_pre_natal",
        "condicao_puerperio_ate_42_dias",
    }
    por_mun = {r["mun"]: r for r in t_mun.to_pylist()}
    assert por_mun["240810"]["sifc"] == 12
    assert por_mun["240810"]["condicao_pre_natal"] == 1563
    assert por_mun["240810"]["condicao_puerperio_ate_42_dias"] == 20
    assert por_mun["355030"]["sifc"] == 5
    assert por_mun["355030"]["condicao_pre_natal"] == 200
    assert por_mun["355030"]["condicao_puerperio_ate_42_dias"] == 0

from __future__ import annotations

import csv
import io
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from etl import e6_carregar as e6


def _criar_csv_sisab(
    caminho: Path,
    colunas_medida: list[str],
    linhas_dados: list[list[str]],
    competencia_texto: str = "MAI/2023",
) -> Path:
    caminho.parent.mkdir(parents=True, exist_ok=True)
    cabecalho = [
        "Secretaria de Atencao Primaria a Saude - SAPS/MS",
        "Dados sujeitos a alteracao",
        "---Descricao dos Filtros Utilizados---",
        f"Competência: {competencia_texto}.",
        "Tipo de Produção: Atendimento Individual.",
        "",
        "Uf;Ibge;Municipio;" + ";".join(colunas_medida) + ";",
    ]
    corpo = [";".join(linha) + ";" for linha in linhas_dados]
    rodape = [
        "",
        "Fonte: Sistema de Informacao em Saude para a Atencao Basica - SISAB;",
        "Dado gerado em: 25 de Novembro de 2026 - 11:57h",
    ]
    conteudo = "\n".join(cabecalho + corpo + rodape) + "\n"
    caminho.write_bytes(conteudo.encode("latin-1"))
    return caminho


def _criar_silver_parquet(caminho: Path, linhas: list[dict[str, object]]) -> Path:
    caminho.parent.mkdir(parents=True, exist_ok=True)
    esquema = pa.schema(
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
    cols = {nome: [linha[nome] for linha in linhas] for nome in esquema.names}
    pq.write_table(pa.table(cols, schema=esquema), caminho)
    return caminho


class FakeCopyContext:
    def __init__(self, on_exit, sql: str) -> None:
        self._on_exit = on_exit
        self._sql = sql
        self._partes: list[str] = []

    def __enter__(self) -> FakeCopyContext:
        return self

    def __exit__(self, *args: object) -> None:
        self._on_exit(self._sql, "".join(self._partes))

    def write(self, data: str) -> None:
        self._partes.append(data)


class FakeCursorPostgres:
    """Simula controle.carga, bronze.sisab_raw e silver.sisab_valor para testes unitarios."""

    def __init__(self, modo_psycopg3: bool = False, carga_previa: tuple[int, str] | None = None) -> None:
        self.modo_psycopg3 = modo_psycopg3
        self.carga_previa = carga_previa
        self.copies: list[tuple[str, str]] = []
        self.executed: list[tuple[str, tuple[object, ...]]] = []
        self.bronze_rows: list[tuple[int, int, str, str, int, str]] = []
        self.silver_rows: list[list[str]] = []
        self._next_carga = 10
        self._next_bronze = 100
        self._result: list[tuple[object, ...]] = []

        if not modo_psycopg3:
            self.copy_expert = self._copy_expert  # type: ignore[assignment]
        else:
            self.copy = self._copy  # type: ignore[assignment]

    def _registrar_copy(self, sql: str, payload: str) -> None:
        self.copies.append((sql, payload))
        leitor = list(csv.reader(io.StringIO(payload)))
        if "COPY bronze.sisab_raw" in sql:
            for row in leitor:
                id_b = self._next_bronze
                self._next_bronze += 1
                self.bronze_rows.append(
                    (id_b, int(row[0]), row[1], row[2], int(row[3]), row[4])
                )
        elif "COPY silver.sisab_valor" in sql:
            self.silver_rows.extend(leitor)

    def _copy_expert(self, sql: str, buf: io.StringIO) -> None:
        self._registrar_copy(sql, buf.read())

    def _copy(self, sql: str) -> FakeCopyContext:
        return FakeCopyContext(self._registrar_copy, sql)

    def execute(self, sql: str, params: tuple[object, ...] = ()) -> None:
        self.executed.append((sql.strip(), params))
        sql_norm = " ".join(sql.split())
        if sql_norm.startswith("SELECT id_carga, status FROM controle.carga"):
            self._result = [self.carga_previa] if self.carga_previa else []
        elif sql_norm.startswith("INSERT INTO controle.carga"):
            id_c = self._next_carga
            self._next_carga += 1
            self._result = [(id_c,)]
        elif sql_norm.startswith("SELECT linha_arquivo, id_bronze FROM bronze.sisab_raw"):
            id_c = int(params[0])
            self._result = [(r[4], r[0]) for r in self.bronze_rows if r[1] == id_c]
        elif sql_norm.startswith("SELECT COUNT(*) FROM silver.sisab_valor"):
            id_c = str(params[0])
            self._result = [(sum(1 for r in self.silver_rows if r[1] == id_c),)]
        else:
            self._result = []

    def fetchone(self) -> tuple[object, ...] | None:
        return self._result[0] if self._result else None

    def fetchall(self) -> list[tuple[object, ...]]:
        return list(self._result)


def test_resolver_config_conexao_prioridade_e_mascaramento() -> None:
    dsn, kwargs, info = e6.resolver_config_conexao(
        dsn=None,
        env={
            "SOFIA_DB_URL": "postgresql://sofia_carga:segredo123@localhost:30544/rede_sofia",
            "SOFIA_DB_HOST": "ignorado",
        },
    )
    assert dsn == "postgresql://sofia_carga:segredo123@localhost:30544/rede_sofia"
    assert kwargs == {}
    assert info["modo"] == "dsn"
    assert "segredo123" not in info["destino"]
    assert "sofia_carga:***@localhost:30544/rede_sofia" in info["destino"]

    dsn2, kwargs2, info2 = e6.resolver_config_conexao(
        dsn=None,
        env={
            "SOFIA_DB_HOST": "localhost",
            "SOFIA_DB_PORT": "30544",
            "PGDATABASE": "rede_sofia",
            "PGUSER": "sofia_carga",
            "SOFIA_DB_PASSWORD": "oculto",
        },
    )
    assert dsn2 is None
    assert kwargs2 == {
        "host": "localhost",
        "port": "30544",
        "dbname": "rede_sofia",
        "user": "sofia_carga",
        "password": "oculto",
    }
    assert "password" not in info2


def test_extrair_linhas_bronze_e_filtros_plano(tmp_path: Path) -> None:
    csv_j = _criar_csv_sisab(
        tmp_path / "bronze" / "sifg" / "SISAB_sifg_202305_J0001.csv",
        ["CID (O981) Sifilis"],
        [["RN", "240810", "NATAL", "12"], ["MG", "317020", "UBERLANDIA", "5"]],
    )
    csv_l = _criar_csv_sisab(
        tmp_path / "bronze" / "condicao" / "SISAB_condicao_202305_L0001.csv",
        ["Pré-natal", "Puericultura"],
        [["RN", "240810", "NATAL", "100", "50"]],
    )

    regs_j = e6.extrair_linhas_bronze_csv(csv_j)
    assert [r.linha_arquivo for r in regs_j] == [1, 2]
    assert [r.cod_municipio for r in regs_j] == ["240810", "317020"]
    assert json.loads(regs_j[0].registro_json)["Ibge"] == "240810"

    silver_path = _criar_silver_parquet(
        tmp_path / "silver" / "silver_sisab_valor.parquet",
        [
            {
                "id_consulta": "J0001",
                "arquivo": csv_j.name,
                "relatorio": "Saúde/Produção",
                "tema": "sifg",
                "tipo_coluna": "cid",
                "filtros": "cid_ciap=CID(O981)",
                "nivel": "municipio",
                "mun": "240810",
                "uf": "RN",
                "ano": 2023,
                "mes": 5,
                "quadrimestre": "Q2",
                "competencia": "202305",
                "medida": "O981",
                "valor": 12,
                "data_geracao": "25 de Novembro de 2026 - 11:57h",
            },
            {
                "id_consulta": "L0001",
                "arquivo": csv_l.name,
                "relatorio": "Saúde/Produção",
                "tema": "condicao",
                "tipo_coluna": "condicao",
                "filtros": "condicao_avaliada=Todas",
                "nivel": "municipio",
                "mun": "240810",
                "uf": "RN",
                "ano": 2023,
                "mes": 5,
                "quadrimestre": "Q2",
                "competencia": "202305",
                "medida": "Pré-natal",
                "valor": 100,
                "data_geracao": "25 de Novembro de 2026 - 11:57h",
            },
        ],
    )

    silver_por_arq = e6.carregar_silver_por_arquivo(silver_path)
    plano_j = e6.montar_plano_carga(tmp_path / "bronze", silver_por_arq, prefixo_lote="J")
    plano_l = e6.montar_plano_carga(tmp_path / "bronze", silver_por_arq, prefixo_lote="L")

    assert [p.lote for p in plano_j] == ["J0001"]
    assert [p.lote for p in plano_l] == ["L0001"]


@pytest.mark.parametrize("modo_psycopg3", [False, True])
def test_carregar_um_arquivo_via_copy_vincula_id_bronze(tmp_path: Path, modo_psycopg3: bool) -> None:
    csv_j = _criar_csv_sisab(
        tmp_path / "bronze" / "sifc" / "SISAB_sifc_202305_J0006.csv",
        ["CID (A50) Sifilis", "CID (A500) Sifilis precoce"],
        [["RN", "240810", "NATAL", "3", "2"], ["MG", "317020", "UBERLANDIA", "4", "0"]],
    )
    linhas_silver = [
        {
            "id_consulta": "J0006",
            "arquivo": csv_j.name,
            "relatorio": "Saúde/Produção",
            "tema": "sifc",
            "tipo_coluna": "cid",
            "filtros": "cid_ciap=CID(A50)",
            "nivel": "municipio",
            "mun": "240810",
            "uf": "RN",
            "ano": 2023,
            "mes": 5,
            "quadrimestre": "Q2",
            "competencia": "202305",
            "medida": "A50",
            "valor": 3,
            "data_geracao": "25 de Novembro de 2026",
        },
        {
            "id_consulta": "J0006",
            "arquivo": csv_j.name,
            "relatorio": "Saúde/Produção",
            "tema": "sifc",
            "tipo_coluna": "cid",
            "filtros": "cid_ciap=CID(A50)",
            "nivel": "municipio",
            "mun": "240810",
            "uf": "RN",
            "ano": 2023,
            "mes": 5,
            "quadrimestre": "Q2",
            "competencia": "202305",
            "medida": "A500",
            "valor": 2,
            "data_geracao": "25 de Novembro de 2026",
        },
        {
            "id_consulta": "J0006",
            "arquivo": csv_j.name,
            "relatorio": "Saúde/Produção",
            "tema": "sifc",
            "tipo_coluna": "cid",
            "filtros": "cid_ciap=CID(A50)",
            "nivel": "municipio",
            "mun": "317020",
            "uf": "MG",
            "ano": 2023,
            "mes": 5,
            "quadrimestre": "Q2",
            "competencia": "202305",
            "medida": "A50",
            "valor": 4,
            "data_geracao": "25 de Novembro de 2026",
        },
    ]

    item = e6.ArquivoPlano(
        caminho_csv=csv_j,
        nome_arquivo=csv_j.name,
        lote="J0006",
        tema="sifc",
        competencia="202305",
        ano=2023,
        linhas_silver_esperadas=3,
    )
    info_banco = {
        "colunas_carga": {
            "fonte",
            "ano",
            "uf",
            "arquivo",
            "hash_arquivo",
            "linhas_origem",
            "linhas_carregadas",
            "status",
            "concluida_em",
            "observacao",
        },
        "pode_atualizar": True,
    }
    cur = FakeCursorPostgres(modo_psycopg3=modo_psycopg3)
    res = e6.carregar_um_arquivo(cur, info_banco, item, linhas_silver)

    assert res["situacao"] == "concluida"
    assert res["linhas_bronze"] == 2
    assert res["linhas_silver"] == 3
    assert len(cur.bronze_rows) == 2
    assert len(cur.silver_rows) == 3
    # 2 medidas de 240810 apontam para id_bronze 100; 1 medida de 317020 aponta para id_bronze 101
    assert [row[0] for row in cur.silver_rows] == ["100", "100", "101"]


def test_idempotencia_pula_concluida_e_bloqueia_falha_previa(tmp_path: Path) -> None:
    csv_j = _criar_csv_sisab(
        tmp_path / "bronze" / "tetn" / "SISAB_tetn_202305_J0004.csv",
        ["CID (A33) Tetano"],
        [["RN", "240810", "NATAL", "1"]],
    )
    item = e6.ArquivoPlano(
        caminho_csv=csv_j,
        nome_arquivo=csv_j.name,
        lote="J0004",
        tema="tetn",
        competencia="202305",
        ano=2023,
        linhas_silver_esperadas=1,
    )
    info_banco = {"colunas_carga": {"fonte", "ano", "arquivo", "hash_arquivo"}, "pode_atualizar": True}

    cur_ok = FakeCursorPostgres(carga_previa=(7, "concluida"))
    r_ok = e6.carregar_um_arquivo(cur_ok, info_banco, item, [])
    assert r_ok["situacao"] == "ja_concluida"
    assert cur_ok.copies == []

    cur_err = FakeCursorPostgres(carga_previa=(8, "falhou"))
    r_err = e6.carregar_um_arquivo(cur_err, info_banco, item, [])
    assert r_err["situacao"] == "bloqueado_status_falhou"
    assert "erro" in r_err


def test_validar_views_gold_aprova_e_detecta_divergencia(tmp_path: Path) -> None:
    gold_mun = tmp_path / "gold_sisab_municipio_ano.parquet"
    pq.write_table(
        pa.table({"mun": ["240810", "317020"], "uf": ["RN", "MG"], "ano": [2023, 2023], "sifg": [10, 5]}),
        gold_mun,
    )

    class FakeGoldCursor:
        def __init__(self, soma_banco: int, n_linhas_banco: int) -> None:
            self.soma_banco = soma_banco
            self.n_linhas_banco = n_linhas_banco
            self._rows: list[tuple[object, ...]] = []

        def execute(self, sql: str, params: tuple[object, ...] = ()) -> None:
            if "information_schema.columns" in sql:
                self._rows = [("cod_municipio",), ("uf",), ("ano",), ("sifg",), ("condicao_pre_natal",)]
            else:
                self._rows = [(self.n_linhas_banco, self.soma_banco)]

        def fetchall(self) -> list[tuple[object, ...]]:
            return list(self._rows)

        def fetchone(self) -> tuple[object, ...]:
            return self._rows[0]

    res_ok = e6.validar_views_gold(FakeGoldCursor(15, 2), gold_mun, None, carga_parcial=False)
    assert res_ok["status"] == "aprovado"

    res_parcial = e6.validar_views_gold(FakeGoldCursor(15, 99), gold_mun, None, carga_parcial=True)
    assert res_parcial["status"] == "aprovado"

    res_err = e6.validar_views_gold(FakeGoldCursor(14, 2), gold_mun, None, carga_parcial=False)
    assert res_err["status"] == "reprovado"
    assert res_err["views"]["gold.sisab_municipio_ano"]["divergencias_soma"][0]["diferenca"] == -1

from __future__ import annotations

import csv
import hashlib
import re
import unicodedata
from collections.abc import Iterator
from pathlib import Path

PADRAO_ARQUIVO_LOTE = re.compile(
    r"^SISAB_(?P<tema>[a-z0-9_-]+)_(?P<competencia>\d{6})_(?P<id_consulta>[A-Z]\d{4})\.csv$"
)
PADRAO_ID_SUFIXO = re.compile(r"_(?P<id_consulta>[A-Z]\d{4})\.csv$")
PADRAO_ID_CONSULTA = re.compile(r"^[A-Z]\d{4}$")

MESES_PT = {
    "jan": 1,
    "fev": 2,
    "mar": 3,
    "abr": 4,
    "mai": 5,
    "jun": 6,
    "jul": 7,
    "ago": 8,
    "set": 9,
    "out": 10,
    "nov": 11,
    "dez": 12,
}


def normalizar_texto(texto: str) -> str:
    # remove acentos e espacos excedentes para comparacao robusta
    sem_acento = unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode("ascii")
    return " ".join(sem_acento.strip().lower().split())


def slug_indicador(texto: str) -> str:
    # converte rotulo de condicao avaliada em identificador seguro para nome de coluna
    sem_acento = unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode("ascii")
    slug = re.sub(r"[^a-z0-9]+", "_", sem_acento.strip().lower()).strip("_")
    return slug or "sem_nome"


def chave_indicador_gold(
    tema: str,
    medida: str,
    tipo_coluna: str = "cid",
    prefixo: str = "",
) -> str:
    # modulos CID agregam subcodigos no proprio tema; condicoes abrem uma coluna por condicao
    if tipo_coluna == "condicao":
        base = f"{tema}_{slug_indicador(medida)}"
    else:
        base = tema
    return f"{prefixo}{base}" if prefixo else base


def sem_ultimo_pv(linha: str) -> str:
    # remove apenas o ';' excedente que o portal deixa ao final de cada linha
    limpa = linha.rstrip("\r\n")
    return limpa[:-1] if limpa.endswith(";") else limpa


def calcular_quadrimestre(mes: int) -> str:
    # converte mes numerico para o padrao Q1, Q2, Q3 do projeto
    return f"Q{(mes - 1) // 4 + 1}"


def formatar_caminho(caminho: Path, base: Path) -> str:
    # exibe caminho relativo a raiz do projeto quando possivel
    try:
        return caminho.resolve().relative_to(base.resolve()).as_posix()
    except ValueError:
        return caminho.as_posix()


def sha256_arquivo(caminho: Path) -> str:
    # calcula hash sha-256 em blocos para nao sobrecarregar memoria
    hasher = hashlib.sha256()
    with caminho.open("rb") as arquivo:
        for bloco in iter(lambda: arquivo.read(65536), b""):
            hasher.update(bloco)
    return hasher.hexdigest()


def info_do_nome(nome: str) -> tuple[str, str]:
    """Extrai (tema, id_consulta) do nome do CSV na camada bronze.

    Aceita tanto o padrao do extrator:
        SISAB_<modulo>_<AAAAMM>_<ID>.csv
    quanto a convencao longa de coleta manual:
        SISAB_<relatorio>_<tema>_<nivel>_<recorte>_<ini>_<fim>_<ID>.csv
    """
    partes = Path(nome).stem.split("_")
    if len(partes) >= 8 and partes[0] == "SISAB" and PADRAO_ID_CONSULTA.match(partes[-1]):
        return partes[2], partes[-1]
    if len(partes) == 4 and partes[0] == "SISAB" and PADRAO_ID_CONSULTA.match(partes[-1]):
        return partes[1], partes[-1]
    raise ValueError(f"nome de arquivo fora do padrao esperado: {nome}")


def parsear_valor_numerico(bruto: str) -> int | float | None:
    # converte valor textual no padrao brasileiro (ponto de milhar, virgula decimal)
    texto = bruto.strip()
    if not texto or texto in {"-", "--", "na", "n/a", "null"}:
        return None

    if "," in texto:
        texto = texto.replace(".", "").replace(",", ".")
    elif re.fullmatch(r"-?\d{1,3}(?:\.\d{3})+", texto):
        texto = texto.replace(".", "")

    try:
        numero = float(texto)
    except ValueError:
        return None

    if numero.is_integer():
        return int(numero)
    return numero


def parsear_numero_estrito(valor: object) -> int | float:
    # converte numero vindo de parquet (ja tipado) ou de csv textual
    if isinstance(valor, bool):
        raise ValueError(f"valor booleano invalido: {valor!r}")
    if isinstance(valor, int):
        return valor
    if isinstance(valor, float):
        return int(valor) if valor.is_integer() else valor
    res = parsear_valor_numerico(str(valor))
    if res is None:
        raise ValueError(f"valor numerico invalido: {valor!r}")
    return res


def gerar_competencias(inicio: str, fim: str) -> list[str]:
    ano_ini, mes_ini = map(int, inicio.split("-"))
    ano_fim, mes_fim = map(int, fim.split("-"))
    competencias: list[str] = []
    ano, mes = ano_ini, mes_ini
    while (ano, mes) <= (ano_fim, mes_fim):
        competencias.append(f"{ano:04d}-{mes:02d}")
        mes += 1
        if mes > 12:
            mes = 1
            ano += 1
    return competencias


def ler_colunas_tabela(caminho: Path) -> list[str]:
    if caminho.suffix.lower() == ".parquet":
        import pyarrow.parquet as pq

        return list(pq.read_schema(caminho).names)
    with caminho.open("r", encoding="utf-8-sig", newline="") as arquivo:
        leitor = csv.DictReader(arquivo)
        return list(leitor.fieldnames or [])


def iterar_tabela(
    caminho: Path,
    colunas: list[str] | None = None,
    batch_size: int = 65536,
) -> Iterator[dict[str, object]]:
    """Itera linhas de uma tabela em Parquet (streaming por batches) ou CSV."""
    if caminho.suffix.lower() == ".parquet":
        import pyarrow.parquet as pq

        pf = pq.ParquetFile(caminho)
        disponiveis = set(pf.schema_arrow.names)
        cols_leitura = [c for c in colunas if c in disponiveis] if colunas else None
        for batch in pf.iter_batches(batch_size=batch_size, columns=cols_leitura):
            dados = batch.to_pydict()
            nomes = list(dados.keys())
            n = batch.num_rows
            for i in range(n):
                yield {col: dados[col][i] for col in nomes}
        return

    with caminho.open("r", encoding="utf-8-sig", newline="") as arquivo:
        leitor = csv.DictReader(arquivo)
        for linha in leitor:
            if colunas is None:
                yield dict(linha)
            else:
                yield {col: linha[col] for col in colunas if col in linha}

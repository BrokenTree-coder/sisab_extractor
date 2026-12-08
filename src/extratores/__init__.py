from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from src.extratores.base import ExtratorBase
from src.extratores.cid import ExtratorCid
from src.extratores.condicao import ExtratorCondicao

# registro central de tipos de extracao suportados.
# para suportar um novo tipo, adicione o arquivo em src/extratores/ e registre aqui.
EXTRATORES: dict[str, type[ExtratorBase]] = {
    "cid": ExtratorCid,
    "condicao": ExtratorCondicao,
}


@dataclass(frozen=True)
class DefinicaoModulo:
    modulo: str
    tipo: str
    prefixo_lote: str
    portal: dict
    periodo: dict
    cfg: dict
    catalogo_origem: Path


def obter_extrator(portal_cfg: dict, modulo_cfg: dict) -> ExtratorBase:
    tipo = str(modulo_cfg.get("tipo", "cid")).strip().lower()
    cls = EXTRATORES.get(tipo)
    if cls is None:
        tipos_validos = ", ".join(sorted(EXTRATORES))
        raise ValueError(f"tipo de modulo invalido: {tipo!r} (suportados: {tipos_validos})")
    return cls(portal_cfg=portal_cfg, modulo_cfg=modulo_cfg)


def carregar_catalogos(
    pasta_catalogos: Path,
    catalogo_unico: Path | None = None,
) -> dict[str, DefinicaoModulo]:
    """Carrega um catalogo especifico ou todos os *.json em config/catalogos/."""
    if catalogo_unico is not None:
        arquivos = [catalogo_unico]
    else:
        arquivos = sorted(pasta_catalogos.glob("*.json"))

    if not arquivos:
        alvo = catalogo_unico if catalogo_unico is not None else pasta_catalogos
        raise FileNotFoundError(f"nenhum catalogo json encontrado em {alvo}")

    definicoes: dict[str, DefinicaoModulo] = {}
    for caminho in arquivos:
        dados = json.loads(caminho.read_text(encoding="utf-8"))
        portal_padrao = dados["portal"]
        periodo_padrao = dados["periodo"]
        prefixo_padrao = str(dados.get("prefixo_lote", "J")).strip().upper()

        for nome_mod, cfg_mod in dados.get("modulos", {}).items():
            if nome_mod in definicoes:
                raise ValueError(
                    f"modulo '{nome_mod}' duplicado em {caminho.name} e "
                    f"{definicoes[nome_mod].catalogo_origem.name}"
                )
            tipo = str(cfg_mod.get("tipo", "cid")).strip().lower()
            if tipo not in EXTRATORES:
                tipos_validos = ", ".join(sorted(EXTRATORES))
                raise ValueError(
                    f"modulo '{nome_mod}' ({caminho.name}) usa tipo desconhecido {tipo!r} "
                    f"(suportados: {tipos_validos})"
                )
            prefixo = str(cfg_mod.get("prefixo_lote", prefixo_padrao)).strip().upper()
            periodo_mod = {**periodo_padrao, **cfg_mod.get("periodo", {})}
            portal_mod = {**portal_padrao, **cfg_mod.get("portal", {})}

            definicoes[nome_mod] = DefinicaoModulo(
                modulo=nome_mod,
                tipo=tipo,
                prefixo_lote=prefixo,
                portal=portal_mod,
                periodo=periodo_mod,
                cfg=cfg_mod,
                catalogo_origem=caminho,
            )

    return definicoes


__all__ = [
    "EXTRATORES",
    "DefinicaoModulo",
    "ExtratorBase",
    "ExtratorCid",
    "ExtratorCondicao",
    "carregar_catalogos",
    "obter_extrator",
]

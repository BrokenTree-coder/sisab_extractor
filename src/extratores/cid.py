from __future__ import annotations

import re
from typing import TYPE_CHECKING

from src.extratores.base import ExtratorBase

if TYPE_CHECKING:
    from playwright.sync_api import Page

PADRAO_CODIGO = re.compile(r"\b(CID|CIAP)\s*\(([A-Z0-9]+)\)")


def extrair_codigos_cid_ciap(texto: str) -> list[str]:
    # extrai pares de sistema e codigo (ex.: CID:O981) a partir do texto do cabecalho
    encontrados = PADRAO_CODIGO.findall(texto.upper())
    return [f"{sistema}:{codigo}" for sistema, codigo in encontrados]


class ExtratorCid(ExtratorBase):
    """Estrategia para modulos filtrados via modal CIAP/CID do SISAB."""

    tipo = "cid"

    @property
    def codigos(self) -> list[dict[str, str]]:
        return list(self.modulo_cfg.get("codigos", []))

    def aplicar_filtros(self, page: Page) -> None:
        from playwright.sync_api import expect

        # abre o modal e marca estritamente cada codigo especificado no catalogo
        page.get_by_role("button", name="CIAP/CID").click()
        modal = page.locator("#modal-default-cid")
        expect(modal).to_be_visible(timeout=15000)

        busca = modal.get_by_role("searchbox", name="Procurar:")
        for item in self.codigos:
            sistema = item["sistema"].upper()
            codigo = item["codigo"].upper()

            busca.fill("")
            busca.fill(codigo.lower())

            padrao = re.compile(
                rf"^{re.escape(sistema)} \({re.escape(codigo)}\)",
                re.IGNORECASE,
            )
            alvo = modal.get_by_role("checkbox", name=padrao)
            expect(alvo.first).to_be_visible(timeout=10000)

            qtd = alvo.count()
            if qtd != 1:
                raise RuntimeError(
                    f"esperado exatamente um checkbox para {sistema} ({codigo}), encontrados: {qtd}"
                )
            if not alvo.first.is_checked():
                alvo.first.check()

        modal.locator("button", has_text="Concluir").click()
        expect(modal).to_be_hidden(timeout=15000)

    def sessao_preservada(self, page: Page) -> bool:
        try:
            linha_ok = page.locator("#selectLinha").input_value() == self.linha_relatorio
            cids_marcados = page.locator("#modal-default-cid input[type='checkbox']:checked").count()
            return linha_ok and cids_marcados == len(self.codigos)
        except Exception:
            return False

    def auditar_especifico(
        self,
        codigos_no_filtro: set[str],
        colunas_medidas: list[str],
    ) -> tuple[list[str], list[str]]:
        erros: list[str] = []
        esperados_set = {
            f"{item['sistema'].upper()}:{item['codigo'].upper()}" for item in self.codigos
        }

        if codigos_no_filtro != esperados_set:
            erros.append(
                f"filtro cid divergente: esperado {sorted(esperados_set)}, "
                f"encontrado {sorted(codigos_no_filtro)}"
            )

        codigos_nas_colunas: list[str] = []
        for col in colunas_medidas:
            extraidos = extrair_codigos_cid_ciap(col)
            if not extraidos:
                erros.append(f"coluna de codigo nao reconhecida no cabecalho: {col}")
            else:
                codigos_nas_colunas.append(extraidos[0])

        colunas_fora_do_catalogo = set(codigos_nas_colunas) - esperados_set
        if colunas_fora_do_catalogo:
            erros.append(f"colunas fora do catalogo esperado: {sorted(colunas_fora_do_catalogo)}")

        return erros, codigos_nas_colunas

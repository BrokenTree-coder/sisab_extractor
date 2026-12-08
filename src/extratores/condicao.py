from __future__ import annotations

from typing import TYPE_CHECKING

from src.extratores.base import ExtratorBase

if TYPE_CHECKING:
    from playwright.sync_api import Page


class ExtratorCondicao(ExtratorBase):
    """Estrategia para modulos de Problema/Condicao Avaliada (select#condicaoAvaliada).

    Nao abre o modal CIAP/CID: seleciona as condicoes desejadas (ou todas as 22
    quando 'condicoes' estiver vazio), pois o portal devolve HTTP 204 se nenhuma
    condicao for marcada.
    """

    tipo = "condicao"

    @property
    def condicoes(self) -> list[str]:
        return list(self.modulo_cfg.get("condicoes", []))

    def aplicar_filtros(self, page: Page) -> None:
        # marca as condicoes no select oculto e atualiza o widget bootstrap-multiselect
        # self.condicoes vazio = todas as condicoes disponiveis no portal
        marcadas = page.evaluate(
            """
            (alvos) => {
                const sel = document.querySelector('#condicaoAvaliada');
                if (!sel) return -1;
                for (const o of sel.options) {
                    o.selected = alvos.length === 0 || alvos.includes(o.value);
                }
                sel.dispatchEvent(new Event('change', { bubbles: true }));
                try { if (window.jQuery) window.jQuery(sel).multiselect('refresh'); } catch (e) {}
                return [...sel.options].filter(o => o.selected).length;
            }
            """,
            self.condicoes,
        )
        if marcadas == -1:
            raise RuntimeError("campo #condicaoAvaliada nao encontrado na pagina")
        if marcadas == 0:
            raise RuntimeError(f"nenhuma condicao marcada (valores pedidos: {self.condicoes})")

    def sessao_preservada(self, page: Page) -> bool:
        try:
            linha_ok = page.locator("#selectLinha").input_value() == self.linha_relatorio
            selecionadas = page.evaluate(
                "() => { const s = document.querySelector('#condicaoAvaliada');"
                " return s ? [...s.options].filter(o => o.selected).map(o => o.value) : []; }"
            )
            if not linha_ok or not selecionadas:
                return False
            if self.condicoes:
                return set(self.condicoes).issubset(set(selecionadas))
            return True
        except Exception:
            return False

    def auditar_especifico(
        self,
        codigos_no_filtro: set[str],
        colunas_medidas: list[str],
    ) -> tuple[list[str], list[str]]:
        erros: list[str] = []

        if codigos_no_filtro:
            erros.append(
                f"modulo de condicao nao deveria ter filtro cid: {sorted(codigos_no_filtro)}"
            )

        colunas_condicoes = [col for col in colunas_medidas if col.strip()]
        if not colunas_condicoes:
            erros.append("nenhuma coluna de condicao avaliada no cabecalho")

        return erros, colunas_condicoes

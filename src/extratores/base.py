from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from playwright.sync_api import Page


class ExtratorBase(ABC):
    """Contrato comum para estrategias especificas de extracao no portal SISAB.

    Para adicionar um novo tipo de extracao sem alterar os existentes:
    1. Crie um novo arquivo em src/extratores/<tipo>.py herdando de ExtratorBase.
    2. Registre a classe em src/extratores/__init__.py (dicionario EXTRATORES).
    3. Adicione um catalogo JSON correspondente em config/catalogos/.
    """

    tipo: str = ""

    def __init__(self, portal_cfg: dict, modulo_cfg: dict) -> None:
        self.portal_cfg = portal_cfg
        self.modulo_cfg = modulo_cfg

    @property
    def coluna_relatorio(self) -> str:
        # permite que o modulo sobrescreva a coluna padrao do portal
        return str(self.modulo_cfg.get("coluna") or self.portal_cfg["coluna"])

    @property
    def linha_relatorio(self) -> str:
        return str(self.modulo_cfg.get("linha") or self.portal_cfg["linha"])

    @property
    def unidade_geografica(self) -> str:
        return str(
            self.modulo_cfg.get("unidade_geografica") or self.portal_cfg["unidade_geografica"]
        )

    @abstractmethod
    def aplicar_filtros(self, page: Page) -> None:
        """Aplica na pagina do SISAB os filtros especificos deste tipo de modulo."""

    @abstractmethod
    def sessao_preservada(self, page: Page) -> bool:
        """Confere se o postback de um mes sem dados manteve eixos e filtros marcados."""

    @abstractmethod
    def auditar_especifico(
        self,
        codigos_no_filtro: set[str],
        colunas_medidas: list[str],
    ) -> tuple[list[str], list[str]]:
        """Executa validacoes especificas sobre filtro e colunas de medida do CSV.

        Retorna uma tupla (erros, colunas_identificadas).
        """

"""Grafico de morbidade por regiao: um painel por regiao, 6 linhas (uma por modulo).

Entrada : data/gold/gold_sisab_uf_ano.parquet (ou .csv) + referencias/municipios_ibge.csv
Saida   : analises/graficos/morbidade_regioes.png (painel 2x3: 5 regioes + Brasil)
          analises/graficos/morbidade_<regiao>.png (um por regiao)
          analises/graficos/morbidade_regiao_ano.csv (tabela usada nos graficos)

Uso: python analises/grafico_morbidade_regiao.py [--linear] [--ano-min 2014] [--ano-max 2026]
"""
import argparse
import csv
import sys
import unicodedata
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RAIZ = Path(__file__).resolve().parent.parent
if str(RAIZ) not in sys.path:
    sys.path.insert(0, str(RAIZ))

from etl.comum import iterar_tabela  # noqa: E402

GOLD_UF_PARQUET = RAIZ / "data" / "gold" / "gold_sisab_uf_ano.parquet"
GOLD_UF_CSV = RAIZ / "data" / "gold" / "gold_sisab_uf_ano.csv"
IBGE = RAIZ / "referencias" / "municipios_ibge.csv"
SAIDA = RAIZ / "analises" / "graficos"

MODULOS = {  # modulo -> (rotulo, cor)
    "sifg": ("Sífilis em gestante", "#d62728"),
    "sifc": ("Sífilis congênita", "#ff7f0e"),
    "toxc": ("Toxoplasmose congênita", "#2ca02c"),
    "hepa": ("Hepatites virais", "#1f77b4"),
    "src": ("Rubéola congênita", "#9467bd"),
    "tetn": ("Tétano neonatal", "#8c564b"),
}
REGIOES = ["Norte", "Nordeste", "Centro-Oeste", "Sudeste", "Sul"]


def carregar():
    with open(IBGE, encoding="utf-8-sig", newline="") as f:
        uf_regiao = {r["uf"]: r["regiao"] for r in csv.DictReader(f)}
    gold_path = GOLD_UF_PARQUET if GOLD_UF_PARQUET.exists() else GOLD_UF_CSV
    dados = defaultdict(lambda: defaultdict(float))  # (regiao, modulo) -> ano -> soma
    for r in iterar_tabela(gold_path):
        regiao = uf_regiao[str(r["uf"])]
        ano = int(r["ano"])
        for m in MODULOS:
            if m not in r:
                continue
            v = float(r[m] or 0)
            dados[(regiao, m)][ano] += v
            dados[("Brasil", m)][ano] += v
    return dados


def desenhar(ax, dados, regiao, anos, log, ano_parcial):
    for m, (rotulo, cor) in MODULOS.items():
        serie = dados[(regiao, m)]
        ys = [serie.get(a, 0) for a in anos]
        # ano parcial: segmento final tracejado
        completos = [a for a in anos if a < ano_parcial]
        ax.plot(completos, [serie.get(a, 0) for a in completos], marker="o", ms=3.5,
                lw=1.8, color=cor, label=rotulo)
        if ano_parcial in anos and completos:
            ax.plot([completos[-1], ano_parcial], [serie.get(completos[-1], 0), serie.get(ano_parcial, 0)],
                    ls="--", lw=1.4, color=cor, marker="o", ms=3.5, mfc="white")
    if log:
        ax.set_yscale("symlog", linthresh=10)
        ax.set_ylim(bottom=0)
    ax.set_title(regiao, fontweight="bold")
    ax.set_xticks(anos)
    ax.set_xticklabels([str(a) if a != ano_parcial else f"{a}*" for a in anos], rotation=60, fontsize=8)
    ax.grid(alpha=0.3)


def slug(txt):
    return unicodedata.normalize("NFKD", txt).encode("ascii", "ignore").decode().lower().replace("-", "_")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--linear", action="store_true", help="eixo Y linear (padrao: symlog)")
    ap.add_argument("--ano-min", type=int, default=2014)
    ap.add_argument("--ano-max", type=int, default=2026)
    a = ap.parse_args()
    log = not a.linear
    anos = list(range(a.ano_min, a.ano_max + 1))
    dados = carregar()
    SAIDA.mkdir(parents=True, exist_ok=True)
    ylabel = "Atendimentos registrados (escala log)" if log else "Atendimentos registrados"
    nota = f"* {a.ano_max}: ano parcial (tracejado). Fonte: SISAB, atendimento individual."

    # tabela de apoio
    with open(SAIDA / "morbidade_regiao_ano.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["regiao", "ano", *MODULOS])
        for reg in REGIOES + ["Brasil"]:
            for ano in anos:
                w.writerow([reg, ano, *[int(dados[(reg, m)].get(ano, 0)) for m in MODULOS]])

    # painel 2x3
    fig, axes = plt.subplots(2, 3, figsize=(18, 9), sharex=True)
    for ax, reg in zip(axes.flat, REGIOES + ["Brasil"]):
        desenhar(ax, dados, reg, anos, log, a.ano_max)
    for ax in axes[:, 0]:
        ax.set_ylabel(ylabel)
    h, l = axes[0, 0].get_legend_handles_labels()
    fig.legend(h, l, loc="lower center", ncol=6, frameon=False)
    fig.suptitle("Morbidade por região — atendimentos por ano e módulo", fontsize=15, fontweight="bold")
    fig.text(0.99, 0.01, nota, fontsize=8, color="gray", ha="right")
    fig.tight_layout(rect=(0, 0.06, 1, 0.96))
    fig.savefig(SAIDA / "morbidade_regioes.png", dpi=150)
    plt.close(fig)

    # um grafico por regiao
    for reg in REGIOES + ["Brasil"]:
        fig, ax = plt.subplots(figsize=(10, 5.5))
        desenhar(ax, dados, reg, anos, log, a.ano_max)
        ax.set_xlabel("Ano")
        ax.set_ylabel(ylabel)
        ax.set_title(f"Morbidade — {reg}", fontsize=14, fontweight="bold")
        ax.legend(frameon=False, fontsize=9)
        fig.text(0.01, 0.01, nota, fontsize=7, color="gray")
        fig.tight_layout(rect=(0, 0.03, 1, 1))
        fig.savefig(SAIDA / f"morbidade_{slug(reg)}.png", dpi=150)
        plt.close(fig)
    print(f"Graficos salvos em {SAIDA}")


if __name__ == "__main__":
    main()

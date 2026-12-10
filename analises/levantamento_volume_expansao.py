"""Levantamento de volume total (Brasil, 2013-04 a 2026-10) para todos os modulos de expansao.

Usa Linha=Brasil, Coluna=CID, Unidade Geografica=Brasil, aproveitando que:
- o portal aceita ate 12 competencias por requisicao;
- todos os CIDs marcados vao em um unico parametro POST (`lsCid`), mantendo apenas ~25 parametros
  por consulta (muito abaixo do limite `maxParameterCount = 512`).

Inclui tambem os 6 modulos atuais (`config/catalogos/morbidades_cid.json`) como linha de base
e verificacao de exatidao contra a camada Gold ja coletada.

Saidas em `analises/levantamento_expansao/`:
  - volume_por_modulo.csv
  - volume_por_cid.csv
  - resumo_levantamento_expansao.md
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import re
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from playwright.sync_api import Page, TimeoutError as PlaywrightTimeoutError, expect, sync_playwright

RAIZ = Path(__file__).resolve().parent.parent
CAT_ATUAL = RAIZ / "config" / "catalogos" / "morbidades_cid.json"
CAT_EXPANSAO = RAIZ / "config" / "catalogo_expansao_morbidades.json"
SAIDA_DIR = RAIZ / "analises" / "levantamento_expansao"

PADRAO_CID_COL = re.compile(r"\bCID\s*\(([A-Z0-9]+)\)", re.IGNORECASE)


def gerar_competencias_yyyymm(inicio_ym: str, fim_ym: str) -> list[str]:
    ano_i, mes_i = map(int, inicio_ym.split("-"))
    ano_f, mes_f = map(int, fim_ym.split("-"))
    res: list[str] = []
    a, m = ano_i, mes_i
    while (a, m) <= (ano_f, mes_f):
        res.append(f"{a:04d}{m:02d}")
        m += 1
        if m > 12:
            m = 1
            a += 1
    return res


def dividir_blocos(itens: list[str], tamanho: int) -> list[list[str]]:
    return [itens[i : i + tamanho] for i in range(0, len(itens), tamanho)]


def parsear_inteiro_br(texto: str) -> int:
    limpo = texto.strip().replace(".", "")
    if not limpo or limpo in {"-", "--"}:
        return 0
    return int(limpo)


def parsear_csv_brasil_cid(caminho: Path) -> dict[str, int]:
    linhas = caminho.read_bytes().decode("latin-1", errors="replace").splitlines()
    idx_cab = next((i for i, l in enumerate(linhas) if l.startswith("Brasil;")), None)
    if idx_cab is None:
        raise RuntimeError(f"cabecalho 'Brasil;' nao encontrado em {caminho.name}")

    cab_raw = linhas[idx_cab][:-1] if linhas[idx_cab].endswith(";") else linhas[idx_cab]
    colunas = cab_raw.split(";")
    mapa_idx_cid: list[tuple[int, str]] = []
    for i, col in enumerate(colunas[1:], start=1):
        m = PADRAO_CID_COL.search(col)
        if m:
            mapa_idx_cid.append((i, m.group(1).upper()))

    totais: dict[str, int] = {}
    for l in linhas[idx_cab + 1 :]:
        s = l.strip()
        if not s:
            continue
        low = s.lower()
        if low.startswith("fonte:") or low.startswith("dado gerado em:"):
            break
        campos = (l[:-1] if l.endswith(";") else l).split(";")
        if campos and campos[0].strip().lower() == "nacional":
            for i, cid in mapa_idx_cid:
                if i < len(campos):
                    totais[cid] = totais.get(cid, 0) + parsear_inteiro_br(campos[i])
    return totais


def preparar_sessao_lote(page: Page, url: str, cids_lote: list[str]) -> int:
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    expect(page.locator("#selectLinha")).to_be_visible(timeout=30000)

    page.locator("#selectLinha").select_option("BRASIL")
    page.locator("#selectcoluna").select_option("CID")
    page.locator("#unidGeo").select_option("brasil")
    expect(page.locator("#competencia button.multiselect")).to_be_visible(timeout=15000)

    page.get_by_role("button", name="CIAP/CID").click()
    expect(page.locator("#modal-default-cid")).to_be_visible(timeout=15000)

    marcados = page.evaluate(
        """
        (alvos) => {
            const setAlvos = new Set(alvos);
            const dt = window.jQuery("#modal-default-cid table").DataTable();
            const re = /\\bCID\\s*\\(([A-Z0-9]+)\\)/i;
            let count = 0;
            for (const tr of dt.rows().nodes().toArray()) {
                const cb = tr.querySelector("input[type='checkbox']");
                if (!cb) continue;
                const m = re.exec(tr.textContent || "");
                if (m && setAlvos.has(m[1].toUpperCase())) {
                    if (!cb.checked) cb.click();
                    count++;
                }
            }
            return count;
        }
        """,
        cids_lote,
    )
    if marcados != len(cids_lote):
        raise RuntimeError(f"esperado marcar {len(cids_lote)} CIDs, marcados {marcados}")

    page.locator("#modal-default-cid button", has_text="Concluir").click()
    expect(page.locator("#modal-default-cid")).to_be_hidden(timeout=15000)
    return marcados


def consultar_bloco_competencias(
    page: Page,
    competencias_bloco: list[str],
    tmp_csv: Path,
    timeout_ms: int = 60000,
) -> dict[str, int]:
    n_ok = page.evaluate(
        """
        (vals) => {
            const sel = document.querySelector("#competencia select");
            if (!sel) return -1;
            const setVals = new Set(vals);
            for (const o of sel.options) {
                o.selected = setVals.has(o.value);
            }
            sel.dispatchEvent(new Event('change', {bubbles: true}));
            try { if (window.jQuery) window.jQuery(sel).multiselect('refresh'); } catch (e) {}
            return [...sel.options].filter(o => o.selected).length;
        }
        """,
        competencias_bloco,
    )
    if n_ok != len(competencias_bloco):
        raise RuntimeError(
            f"esperado marcar {len(competencias_bloco)} competencias, marcadas {n_ok}"
        )

    resposta_204 = False
    download_ok = False

    def on_resp(resp) -> None:
        nonlocal resposta_204
        if (
            "RelSauProducao" in resp.url
            and resp.request.method == "POST"
            and resp.status == 204
        ):
            resposta_204 = True

    def on_dl(_dl) -> None:
        nonlocal download_ok
        download_ok = True

    page.on("response", on_resp)
    page.on("download", on_dl)
    page.get_by_role("button", name="Download").click()

    try:
        with page.expect_download(timeout=timeout_ms) as dl_info:
            page.get_by_role("link", name="Csv").click()
            decorrido = 0
            while not resposta_204 and not download_ok and decorrido < timeout_ms:
                page.wait_for_timeout(200)
                decorrido += 200
            if resposta_204:
                return {}
        dl_info.value.save_as(tmp_csv)
    except PlaywrightTimeoutError as exc:
        raise RuntimeError(f"timeout aguardando download do bloco {competencias_bloco[0]}..{competencias_bloco[-1]}") from exc
    finally:
        page.remove_listener("response", on_resp)
        page.remove_listener("download", on_dl)

    return parsear_csv_brasil_cid(tmp_csv)


def carregar_descricoes_cid() -> dict[str, str]:
    desc: dict[str, str] = {}
    for nome, col in [("CID-10-CATEGORIAS.CSV", "CAT"), ("CID-10-SUBCATEGORIAS.CSV", "SUBCAT")]:
        p = RAIZ / "referencias" / nome
        if not p.exists():
            continue
        with p.open("r", encoding="latin-1", newline="") as f:
            for r in csv.DictReader(f, delimiter=";"):
                cod = (r.get(col) or "").strip().upper()
                if cod:
                    desc[cod] = (r.get("DESCRICAO") or "").strip()
    return desc


def main() -> None:
    ap = argparse.ArgumentParser(description="Levantamento de volume de atendimentos dos modulos de expansao no SISAB.")
    ap.add_argument("--tamanho-lote-cid", type=int, default=85, help="Qtd de CIDs por lote (padrao: 85)")
    ap.add_argument("--meses-por-bloco", type=int, default=12, help="Qtd de competencias por consulta (max portal: 12)")
    args = ap.parse_args()

    if not (1 <= args.meses_por_bloco <= 12):
        raise SystemExit("o portal SISAB aceita de 1 a 12 competencias por consulta.")

    cat_atual = json.loads(CAT_ATUAL.read_text(encoding="utf-8"))
    cat_exp = json.loads(CAT_EXPANSAO.read_text(encoding="utf-8"))

    modulos_meta: dict[str, dict] = {}
    for origem, cat in [("atual", cat_atual), ("expansao", cat_exp)]:
        for mod, cfg in cat["modulos"].items():
            modulos_meta[mod] = {
                "modulo": mod,
                "origem": origem,
                "nome": cfg["nome"],
                "bloco": cfg.get("bloco", "Atual (ja coletado)"),
                "lista_morbidade_datasus": cfg.get("lista_morbidade_datasus", ""),
                "codigos": [c["codigo"].upper() for c in cfg["codigos"]],
            }

    todos_cids = sorted({c for m in modulos_meta.values() for c in m["codigos"]})
    cid_para_modulo = {c: m["modulo"] for m in modulos_meta.values() for c in m["codigos"]}

    competencias = gerar_competencias_yyyymm(cat_exp["periodo"]["inicio"], cat_exp["periodo"]["fim"])
    blocos_tempo = dividir_blocos(competencias, args.meses_por_bloco)
    lotes_cid = dividir_blocos(todos_cids, args.tamanho_lote_cid)

    total_reqs = len(blocos_tempo) * len(lotes_cid)
    print(
        f"Levantamento: {len(modulos_meta)} modulos ({len(todos_cids)} CIDs) em "
        f"{len(lotes_cid)} lotes de CID x {len(blocos_tempo)} blocos de ate {args.meses_por_bloco} meses "
        f"= {total_reqs} consultas."
    )

    total_por_cid: dict[str, int] = defaultdict(int)
    recente_por_cid: dict[str, int] = defaultdict(int)  # blocos que cobrem >= 2022
    blocos_com_dados_cid: dict[str, int] = defaultdict(int)

    SAIDA_DIR.mkdir(parents=True, exist_ok=True)
    tmp_csv = Path("/tmp/levantamento_sisab_tmp.csv")
    url = cat_exp["portal"]["url"]

    t0 = time.perf_counter()
    req_idx = 0

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        try:
            for idx_lote, cids_lote in enumerate(lotes_cid, start=1):
                print(f"\n=== Lote CID {idx_lote}/{len(lotes_cid)} ({len(cids_lote)} CIDs: {cids_lote[0]}..{cids_lote[-1]}) ===")
                context = browser.new_context(accept_downloads=True)
                page = context.new_page()
                sessao_ok = False

                try:
                    for idx_bloco, bloco in enumerate(blocos_tempo, start=1):
                        req_idx += 1
                        rotulo_bloco = f"{bloco[0]}..{bloco[-1]}"
                        eh_recente = bloco[-1] >= "202201"

                        sucesso = False
                        for tentativa in range(1, 4):
                            try:
                                if not sessao_ok:
                                    preparar_sessao_lote(page, url, cids_lote)
                                    sessao_ok = True

                                t_req = time.perf_counter()
                                parciais = consultar_bloco_competencias(page, bloco, tmp_csv)
                                dur = time.perf_counter() - t_req

                                soma_bloco = 0
                                for cid, val in parciais.items():
                                    total_por_cid[cid] += val
                                    if val > 0:
                                        blocos_com_dados_cid[cid] += 1
                                    if eh_recente:
                                        recente_por_cid[cid] += val
                                    soma_bloco += val

                                print(
                                    f"  [{req_idx:>2}/{total_reqs}] lote {idx_lote} | {rotulo_bloco} ({len(bloco):>2}m): "
                                    f"{len(parciais):>2} CIDs com registro | soma={soma_bloco:>10,} | {dur:.2f}s"
                                )
                                if not parciais:
                                    # 204 pode resetar formulario JSF; recria sessao por seguranca
                                    sessao_ok = False
                                sucesso = True
                                break
                            except Exception as exc:
                                print(f"  [aviso] tentativa {tentativa}/3 falhou em {rotulo_bloco}: {exc}")
                                sessao_ok = False
                                context.close()
                                context = browser.new_context(accept_downloads=True)
                                page = context.new_page()
                                time.sleep(5 * tentativa)

                        if not sucesso:
                            raise RuntimeError(f"falha definitiva no lote {idx_lote}, bloco {rotulo_bloco}")

                        if idx_bloco < len(blocos_tempo):
                            time.sleep(random.uniform(1.2, 2.2))
                finally:
                    context.close()
        finally:
            browser.close()
            tmp_csv.unlink(missing_ok=True)

    dur_total = time.perf_counter() - t0
    descricoes_cid = carregar_descricoes_cid()

    # Consolida por CID
    linhas_cid = []
    for cid in todos_cids:
        mod = cid_para_modulo[cid]
        linhas_cid.append(
            {
                "codigo_cid": cid,
                "modulo": mod,
                "origem": modulos_meta[mod]["origem"],
                "descricao_cid": descricoes_cid.get(cid, ""),
                "total_2013_2026": total_por_cid.get(cid, 0),
                "total_recente_2022_2026": recente_por_cid.get(cid, 0),
                "blocos_com_dados": blocos_com_dados_cid.get(cid, 0),
            }
        )
    linhas_cid.sort(key=lambda r: (-r["total_2013_2026"], r["codigo_cid"]))

    with (SAIDA_DIR / "volume_por_cid.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(linhas_cid[0].keys()))
        w.writeheader()
        w.writerows(linhas_cid)

    # Consolida por modulo
    linhas_mod = []
    for mod, info in modulos_meta.items():
        cods = info["codigos"]
        tot = sum(total_por_cid.get(c, 0) for c in cods)
        rec = sum(recente_por_cid.get(c, 0) for c in cods)
        cids_com_registro = sum(1 for c in cods if total_por_cid.get(c, 0) > 0)
        cid_top = max(cods, key=lambda c: total_por_cid.get(c, 0))
        linhas_mod.append(
            {
                "modulo": mod,
                "origem": info["origem"],
                "nome": info["nome"],
                "bloco": info["bloco"],
                "qtd_cids_catalogo": len(cods),
                "qtd_cids_com_registro": cids_com_registro,
                "total_2013_2026": tot,
                "total_recente_2022_2026": rec,
                "cid_principal": cid_top,
                "total_cid_principal": total_por_cid.get(cid_top, 0),
            }
        )
    linhas_mod.sort(key=lambda r: (-r["total_2013_2026"], r["modulo"]))

    with (SAIDA_DIR / "volume_por_modulo.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(linhas_mod[0].keys()))
        w.writeheader()
        w.writerows(linhas_mod)

    # Gera resumo Markdown ranqueado
    md = [
        "# Levantamento de Volume de Atendimentos — Expansão SISAB (`2013-04` a `2026-10`)",
        "",
        f"- Gerado em (UTC): `{datetime.now(timezone.utc).isoformat(timespec='seconds')}`",
        f"- Escopo consultado: **{len(modulos_meta)} módulos ({len(todos_cids)} códigos CID)** — 6 atuais (benchmark) + 47 candidatos de expansão.",
        f"- Estratégia de coleta: `Unidade Geográfica = Brasil`, `Linha = Brasil`, `Coluna = CID`, {len(lotes_cid)} lotes de até {args.tamanho_lote_cid} CIDs × {len(blocos_tempo)} blocos de até {args.meses_por_bloco} competências ({total_reqs} consultas em {dur_total:.1f}s).",
        "",
        "## 1. Validação contra a camada Gold atual (6 módulos já coletados)",
        "",
        "| Módulo | Total Levantado (12m/bloco) | CID Principal |",
        "| :--- | :---: | :--- |",
    ]
    for r in [x for x in linhas_mod if x["origem"] == "atual"]:
        md.append(f"| `{r['modulo']}` ({r['nome']}) | **{r['total_2013_2026']:,}** | `{r['cid_principal']}` ({r['total_cid_principal']:,}) |")

    md.extend([
        "",
        "## 2. Ranking Completo de Volume — Todos os 53 Módulos (Atuais + Expansão)",
        "",
        "| # | Origem | Módulo | Morbidade | Total (`2013-04`..`2026-10`) | Recente (`~2022`..`2026`) | CIDs c/ dados | CID Principal |",
        "| :---: | :---: | :--- | :--- | :---: | :---: | :---: | :--- |",
    ])
    for pos, r in enumerate(linhas_mod, start=1):
        tag = "**ATUAL**" if r["origem"] == "atual" else "expansão"
        md.append(
            f"| {pos} | {tag} | `{r['modulo']}` | {r['nome']} | **{r['total_2013_2026']:,}** | "
            f"{r['total_recente_2022_2026']:,} | {r['qtd_cids_com_registro']}/{r['qtd_cids_catalogo']} | "
            f"`{r['cid_principal']}` ({r['total_cid_principal']:,}) |"
        )

    md.append("")
    (SAIDA_DIR / "resumo_levantamento_expansao.md").write_text("\n".join(md), encoding="utf-8")

    print(f"\nLevantamento concluido em {dur_total:.1f}s!")
    print(f"Arquivos salvos em: {SAIDA_DIR}")
    print("\nTop 20 modulos por volume total:")
    for pos, r in enumerate(linhas_mod[:20], start=1):
        print(
            f"  {pos:>2}. [{r['origem']:<8}] {r['modulo']:<12} | total={r['total_2013_2026']:>11,} | "
            f"cids={r['qtd_cids_com_registro']:>2}/{r['qtd_cids_catalogo']:<2} | {r['nome']}"
        )


if __name__ == "__main__":
    main()

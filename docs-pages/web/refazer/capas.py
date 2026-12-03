"""Põe a capa Lab Livre em todos os anexos de oficiais/ que ainda não têm.

Uso: python3 capas.py <pdf-do-2o-relatorio-na-idv-nova>

- 2º relatório: o miolo vem do relatório refeito na IDV nova (faixas de página abaixo) e ganha capa.
- 4º relatório: o anexo já está na IDV, mas começa sem capa; a capa é acrescentada.
- v1 do 3º, GraphRAG e Detalhamento do Datathon: a capa Gov Hub (página 1) é trocada.
  GraphRAG e Detalhamento recebem também o rodapé novo, de overlays/ (gera_overlays.cjs).
O original de cada PDF trocado fica em oficiais/_antigos/ ou, para o 4º, em oficiais/_sem_capa/ (só na primeira vez).
"""
import html, json, shutil, subprocess, sys, tempfile
from pathlib import Path
from pypdf import PdfReader, PdfWriter, Transformation

aqui = Path(__file__).parent
of = aqui.parent / "oficiais"
r2 = PdfReader(sys.argv[1])
CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
DATAS = {"2º": "29/05/2026", "3º": "31/08/2026", "4º": "02/11/2026"}
# faixas (1-based, inclusivas) dos anexos no 2º relatório refeito na IDV nova
FAIXAS_R2 = {"II": (30, 38), "III": (39, 40), "IV": (41, 41), "V": (42, 50), "VI": (51, 55)}
V1 = [("catalogo-de-fontes-de-dados-v1", "Catálogo de Fontes de Dados, versão 1", "I", "Meta 01 · Produto 2"),
      ("modelo-conceitual-logico-e-fisico-v1", "Modelo Conceitual, Lógico e Físico, versão 1", "IV", "Meta 02 · Produto 3"),
      ("dicionario-de-dados-v1", "Dicionário de Dados, versão 1", "V", "Meta 02 · Produto 3")]

lista = json.loads((of / "lista.json").read_text())
jobs = []  # (slug, titulo, anexo, rel, meta, modo)
for d in lista:
    if not d.get("pdf"):
        continue
    rel = d["relatorio"][:2]
    if rel == "2º" and d["anexo"] in FAIXAS_R2:
        jobs.append((d["slug"], d["titulo"], d["anexo"], rel, d["meta_produto"], "r2"))
    elif rel == "4º":
        jobs.append((d["slug"], d["titulo"], d["anexo"], rel, d["meta_produto"], "acrescenta"))
    elif d["slug"] in ("graphrag-de-metadados", "detalhamento-do-datathon-do-pnc"):
        jobs.append((d["slug"], d["titulo"], d["anexo"], rel, d["meta_produto"], "overlay"))
jobs += [(s, t, a, "3º", m, "troca") for s, t, a, m in V1]

e = html.escape
css = (aqui.parent / "tokens.css").read_text()
capas = "".join(f'''<div class="pg">
 <svg class="sh" viewBox="0 0 100 100" style="right:-1px;bottom:-1px;width:104mm;height:104mm;color:var(--primary-purple);transform:rotate(180deg)"><path fill="currentColor" d="M0 0h100a100 100 0 0 1-100 100z"/></svg>
 <svg class="sh" viewBox="0 0 266 100" style="left:-26mm;top:64mm;width:74mm;height:27.8mm;color:var(--bg-peach)"><rect width="266" height="100" rx="50" fill="currentColor"/></svg>
 <svg class="sh" viewBox="0 0 100 100" style="right:-12mm;top:22mm;width:40mm;height:40mm;color:var(--dark-navy)"><path fill="currentColor" fill-rule="evenodd" d="M50 0a50 50 0 1 0 0 100a50 50 0 1 0 0-100zM50 25.6a24.4 24.4 0 1 1 0 48.8a24.4 24.4 0 1 1 0-48.8z"/></svg>
 <img class="logo" src="logo/lab-livre-blue.svg">
 <div class="conteudo"><h1>{e(t)}</h1>
 <p>Anexo {a} do {rel} Relatório Parcial, entregue em {DATAS[rel]}. {e(m)}. TED nº 01/2026/SGE/SE/MINC.</p></div>
 <div class="parceiros"><img src="logo/unb-dark-outlined.svg"><img src="logo/govhub-black.svg"><img src="logo/cultura_positivo-defeso.svg"></div>
</div>''' for _, t, a, rel, m, _ in jobs)
# mesmo desenho da capa de gera_overlays.cjs
pagina = f'''<!doctype html><meta charset="utf-8"><style>{css}
@page{{size:A4;margin:0}} html,body{{margin:0;background:#fff}}
.pg{{position:relative;width:210mm;height:297mm;overflow:hidden;page-break-after:always;font-family:var(--font-family-base);color:var(--dark-navy)}}
.sh{{position:absolute;display:block}} .logo{{position:absolute;left:20mm;top:20mm;height:12mm}}
.conteudo{{position:absolute;left:20mm;right:20mm;top:46%;transform:translateY(-30%)}}
.conteudo h1{{font-family:var(--font-family-heading);font-weight:700;text-transform:uppercase;font-size:46px;line-height:1.04;color:var(--dark-navy);margin:0 0 18px;max-width:14ch}}
.conteudo p{{font-size:14px;line-height:1.55;max-width:46ch;color:var(--text-body);margin:0}}
.parceiros{{position:absolute;left:20mm;bottom:16mm;display:flex;align-items:center;gap:24px}} .parceiros img{{height:26px}}
</style>{capas}'''

with tempfile.TemporaryDirectory() as tmp:
    h = aqui / "_capas_tmp.html"
    h.write_text(pagina)
    out = Path(tmp) / "capas.pdf"
    subprocess.run([CHROME, "--headless", "--disable-gpu", "--no-pdf-header-footer", "--virtual-time-budget=8000",
                    f"--print-to-pdf={out}", h.as_uri()], check=True, capture_output=True)
    h.unlink()
    cap = PdfReader(out)
    assert len(cap.pages) == len(jobs), (len(cap.pages), len(jobs))
    (of / "_antigos").mkdir(exist_ok=True)
    for (slug, _, a, _, _, modo), capa in zip(jobs, cap.pages):
        alvo = of / f"{slug}.pdf"
        # _antigos/ já guarda a v1 de alguns slugs do 4º; o anexo do 4º sem capa vai para _sem_capa/
        guarda = of / ("_sem_capa" if modo == "acrescenta" else "_antigos") / f"{slug}.pdf"
        guarda.parent.mkdir(exist_ok=True)
        if not guarda.exists():
            shutil.copy(alvo, guarda)
        orig = PdfReader(guarda)  # sempre do original, para rodar de novo sem empilhar capas
        w = PdfWriter()
        w.add_page(capa)
        if modo == "r2":
            i, f = FAIXAS_R2[a]
            for pg in r2.pages[i - 1 : f]:
                w.add_page(pg)
        elif modo == "acrescenta":
            for pg in orig.pages:
                w.add_page(pg)
        elif modo == "troca":
            for pg in orig.pages[1:]:
                w.add_page(pg)
        else:  # overlay: capa nova + rodapé novo carimbado no miolo
            over = PdfReader(aqui / "overlays" / f"{slug}.pdf")
            assert len(over.pages) == len(orig.pages), slug
            for pg, ov in zip(orig.pages[1:], over.pages[1:]):
                sx = float(pg.mediabox.width) / float(ov.mediabox.width)
                sy = float(pg.mediabox.height) / float(ov.mediabox.height)
                pg.merge_transformed_page(ov, Transformation().scale(sx, sy))
                w.add_page(pg)
        w.write(alvo)
        for d in lista:
            if d["slug"] == slug:
                d["paginas"] = len(w.pages)
                if modo == "r2":
                    d["idv_antiga"] = False
        print(f"{slug}: {modo}, {len(w.pages)} p.")
(of / "lista.json").write_text(json.dumps(lista, ensure_ascii=False, indent=1) + "\n")

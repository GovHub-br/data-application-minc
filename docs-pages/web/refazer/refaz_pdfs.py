"""Troca capa e rodapé dos PDFs oficiais pela identidade Lab Livre, sem mexer no conteúdo.

Uso: python3 refaz_pdfs.py <pasta-com-os-pdfs-oficiais> <pasta-de-saida>
Lê lista.json e overlays/<slug>.pdf (gerados por gera_overlays.cjs).
3º relatório: a página 1 (capa Gov Hub) é substituída pela capa nova.
2º relatório: a capa nova é acrescentada antes da página 1.
Nas demais páginas, o rodapé novo é carimbado por cima do antigo.
"""
import json, sys
from pathlib import Path
from pypdf import PdfReader, PdfWriter, Transformation

origem, saida = Path(sys.argv[1]), Path(sys.argv[2])
saida.mkdir(parents=True, exist_ok=True)
aqui = Path(__file__).parent
for d in json.load(open(aqui / "lista.json")):
    if not d.get("pdf"):
        continue
    orig = PdfReader(origem / Path(d["pdf"]).name)
    over = PdfReader(aqui / "overlays" / f"{d['slug']}.pdf")
    troca = d["relatorio"].startswith("3º")
    conteudo = orig.pages[1:] if troca else orig.pages
    assert len(over.pages) == len(conteudo) + 1, (d["slug"], len(over.pages), len(conteudo))
    w = PdfWriter()
    w.add_page(over.pages[0])
    for pg, ov in zip(conteudo, over.pages[1:]):
        sx = float(pg.mediabox.width) / float(ov.mediabox.width)
        sy = float(pg.mediabox.height) / float(ov.mediabox.height)
        pg.merge_transformed_page(ov, Transformation().scale(sx, sy))
        w.add_page(pg)
    w.write(saida / f"{d['slug']}.pdf")
    print(d["slug"], len(w.pages), "páginas")

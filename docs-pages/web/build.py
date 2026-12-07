"""Monta o site publicado no GitHub Pages em docs-pages/site/.

1. Atualiza prs.json com os PRs aceitos mais recentes (gh). Sem rede ou sem gh,
   segue com o prs.json versionado e avisa.
2. Regenera as páginas que saem de dados: tecnico.html, eixos.html, conjuntos.html.
3. Copia para docs-pages/site/ só o que o navegador precisa.

Uso:  python3 docs-pages/web/build.py
"""
import shutil, subprocess, sys
from pathlib import Path

aqui = Path(__file__).parent
saida = aqui.parent / "site"
REPO = "GovHub-br/data-application-minc"
# fica fora do site: scripts, insumos e os PDFs originais sem capa
FORA = shutil.ignore_patterns("*.py", "*.txt", "*.cjs", "refazer", "_antigos", "_originais", "_sem_capa", "__pycache__", "prs.json")


def atualiza_prs():
    try:
        r = subprocess.run(["gh", "pr", "list", "-R", REPO, "--state", "merged", "-L", "20",
                            "--json", "number,title,mergedAt,author"], capture_output=True, text=True, timeout=60, check=True)
    except (OSError, subprocess.SubprocessError) as erro:
        print(f"aviso: prs.json não atualizado ({erro}); segue com o versionado", file=sys.stderr)
        return
    (aqui / "prs.json").write_text(r.stdout)
    print("prs.json atualizado", flush=True)


atualiza_prs()
for gerador in ("gera_tecnico.py", "gera_eixos.py", "gera_conjuntos.py"):
    subprocess.run([sys.executable, str(aqui / gerador)], check=True)
shutil.rmtree(saida, ignore_errors=True)
shutil.copytree(aqui, saida, ignore=FORA)
print(f"site em {saida}")

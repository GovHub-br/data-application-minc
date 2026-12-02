"""Gera tecnico.html do mock a partir do acervo (src/_data) e do cabeçalho/rodapé de diagnostico.html."""
import html, json, re
from pathlib import Path

aqui = Path(__file__).parent
dados = aqui.parent / "src" / "_data"
dbt = json.loads((dados / "dbt.json").read_text())
air = json.loads((dados / "airflow.json").read_text())
ent = json.loads((dados / "entregas.json").read_text())
base = (aqui / "diagnostico.html").read_text()
topo = base[: base.index('<section class="hero"')]
topo = topo.replace('<a class="ativo" href="diagnostico.html">', '<a href="diagnostico.html">').replace('<a href="tecnico.html">Técnico</a>', '<a class="ativo" href="tecnico.html">Técnico</a>')
rodape = base[base.index('<footer class="rodape">') : base.index("<script>")]
e = html.escape
t = dbt["totais"]

modelos = [[m["nome"], m["dominio"], m["camada"], m["materializacao"] or "", len(m["depende_de"]), m["testes"], (m["descricao"] or "")[:220]] for m in dbt["modelos"]]
dags = "".join(f'<tr><td><code>{e(d["dag_id"])}</code><small>{e(d.get("descricao") or "")}</small></td><td>{e(d["fonte"])}</td><td>{e(d["schedule"] or "—")}</td></tr>' for d in air["dags"])
# prs.json: `gh pr list --state merged -L 20 --json number,title,mergedAt,author > prs.json` (precisa de rede)
prs = json.loads((aqui / "prs.json").read_text())
REPO = "https://github.com/GovHub-br/data-application-minc/pull/"
entregas = "".join(
    f'<tr><td class="nowrap">{p["mergedAt"][8:10]}/{p["mergedAt"][5:7]}/{p["mergedAt"][:4]}</td>'
    f'<td><a href="{REPO}{p["number"]}">#{p["number"]}</a></td><td>{e(p["title"])}</td>'
    f'<td>{e(p["author"].get("name") or p["author"]["login"])}</td></tr>'
    for p in sorted(prs, key=lambda p: p["mergedAt"], reverse=True))

corpo = f'''<section class="hero" data-enter>
<div class="wrap" style="grid-template-columns:1.4fr 1fr;padding:56px 24px 64px">
<div><span class="kicker">Para quem constrói</span>
<h1 class="titulo">Como o dado chega até aqui</h1>
<p>O caminho da origem ao consumo, as rotinas que o percorrem e o inventário completo das tabelas, lidos do repositório.</p></div>
<div class="selo"><strong>Em números</strong>{t["modelos"]} tabelas · {t["testes"]} verificações<br>{air["totais"]["dags"]} rotinas de {air["totais"]["fontes"]} fontes · {air["totais"]["clientes"]} clientes de API<br>{ent["totais"]["entregas"]} entregas em {ent["totais"]["pull_requests"]} pull requests</div>
</div></section>

<section style="padding-top:40px"><div class="wrap">
<div class="quadro" style="margin-top:0"><header><span class="num">01</span><h2 class="titulo">O caminho</h2></header>
<div class="rota tec-caminho">
<a><b>API</b><strong>Cliente e DAG</strong><span>Fala com o sistema de origem e grava o dado cru, sem corrigir nada.</span></a>
<a><b>Bronze</b><strong>Cópia fiel</strong><span>O dado como veio, tipado só o necessário.</span></a>
<a><b>Silver</b><strong>Regras de negócio</strong><span>Limpeza e padronização de cada fonte.</span></a>
<a><b>Interm.</b><strong>Cruzamento</strong><span>Junta fontes e transforma as Silvers.</span></a>
<a><b>Gold</b><strong>Consumo</strong><span>O que painel, relatório e consulta leem.</span></a>
</div>
<p class="saida"><b>→ Regra</b> o dado bruto não é corrigido na ingestão. A limpeza fica no dbt, versionada, testada e visível no histórico.</p></div>

<div class="quadro" id="inventario"><header><span class="num">02</span><h2 class="titulo">Inventário das tabelas</h2></header>
<div class="diag-ctrl"><input id="busca" type="search" placeholder="Buscar tabela, fonte ou descrição" aria-label="Buscar tabela">
<button data-c="" aria-pressed="true">Todas</button><button data-c="bronze" aria-pressed="false">Bronze</button><button data-c="silver" aria-pressed="false">Silver</button><button data-c="intermediate" aria-pressed="false">Intermediate</button><button data-c="gold" aria-pressed="false">Gold</button>
<span class="sep"></span><span id="conta" aria-live="polite"></span></div>
<div class="tabela" style="margin-top:12px;max-height:560px;overflow:auto"><table><thead><tr><th>Tabela</th><th>Fonte</th><th>Camada</th><th>Materialização</th><th>Depende de</th><th>Verif.</th></tr></thead><tbody id="inv"></tbody></table></div></div>

<div class="quadro"><header><span class="num">03</span><h2 class="titulo">Rotinas de coleta</h2></header>
<div class="tabela"><table><thead><tr><th>Rotina</th><th>Fonte</th><th>Periodicidade</th></tr></thead><tbody>{dags}</tbody></table></div></div>

<div class="quadro"><header><span class="num">04</span><h2 class="titulo">Últimas entregas</h2></header>
<p>Os {len(prs)} pull requests aceitos mais recentes, do mais novo para o mais antigo.</p>
<div class="tabela"><table><thead><tr><th>Data</th><th>PR</th><th>Entrega</th><th>Autoria</th></tr></thead><tbody>{entregas}</tbody></table></div></div>
</div></section>
'''

js = '''<script>
const M = %s;
(() => {
  const tb = document.getElementById('inv'), busca = document.getElementById('busca'), conta = document.getElementById('conta');
  let camada = '';
  const esc = s => String(s).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
  const desenha = () => {
    const q = busca.value.trim().toLowerCase();
    const f = M.filter(m => (!camada || m[2] === camada) && (!q || (m[0] + ' ' + m[1] + ' ' + m[6]).toLowerCase().includes(q)));
    tb.innerHTML = f.slice(0, 300).map(m => `<tr><td><code>${esc(m[0])}</code><small>${esc(m[6])}</small></td><td>${esc(m[1])}</td><td><span class="pill">${m[2]}</span></td><td>${m[3] || '—'}</td><td class="num">${m[4]}</td><td class="num">${m[5]}</td></tr>`).join('');
    conta.textContent = f.length > 300 ? `${f.length} tabelas, mostrando 300` : `${f.length} tabelas`;
  };
  busca.addEventListener('input', desenha);
  document.querySelectorAll('[data-c]').forEach(b => b.addEventListener('click', () => {
    camada = b.dataset.c; document.querySelectorAll('[data-c]').forEach(x => x.setAttribute('aria-pressed', x === b)); desenha();
  }));
  desenha();
})();
</script>
</body>
</html>
''' % json.dumps(modelos, ensure_ascii=False).replace("</", "<\\/")

(aqui / "tecnico.html").write_text(topo + corpo + rodape + js)
print("tecnico.html:", len(modelos), "tabelas")

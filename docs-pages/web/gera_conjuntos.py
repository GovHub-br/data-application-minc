"""Gera conjuntos.html: três formas de apresentar os conjuntos de dados.
Lê a curadoria em src/dominios.yml e o inventário em src/_data/dbt.json."""
import html, json, math
from pathlib import Path
import yaml

aqui = Path(__file__).parent
src = aqui.parent / "src"
doms = [d for d in yaml.safe_load((src / "dominios.yml").read_text())["dominios"] if d["slug"] != "metadata"]
dbt = json.loads((src / "_data" / "dbt.json").read_text())
base = (aqui / "diagnostico.html").read_text()
topo = base[: base.index('<section class="hero"')]
topo = topo.replace('<a class="ativo" href="diagnostico.html">', '<a href="diagnostico.html">').replace('<a href="conjuntos.html">Conjuntos de dados</a>', '<a class="ativo" href="conjuntos.html">Conjuntos de dados</a>')
rodape = base[base.index('<footer class="rodape">') : base.index("<script>")]
e = html.escape

# eixo de cada conjunto (o dominios.yml ainda não declara eixo)
EIXO = {"cotas": "2", "agentes": "2", "snc": "1", "senado": "3", "palmares": "3", "ancine_salas": "5",
        "iphan": "3", "ibram": "3", "cnefe": "5", "snbp": "5", "ibge_territorial": "T"}
NOME_EIXO = {"1": "Eixo 1", "2": "Eixo 2", "3": "Eixo 3", "5": "Eixo 5", "T": "Transversal"}
def estado(d):
    if d.get("meta"): return ("ok", "Com resultado")
    if d.get("sem_modelos"): return ("inicio", "Carregado, sem tabela de uso")
    return ("parcial", "Tratado, indicador a construir")

dados = [{"slug": d["slug"], "rotulo": d["rotulo"], "sub": d.get("subtitulo", ""), "eixo": EIXO.get(d["slug"], "T"),
          "estado": estado(d), "contexto": d.get("contexto", ""), "faz": d.get("o_que_faz", ""),
          "perguntas": d.get("perguntas", []), "sistemas": d.get("sistemas", []), "armadilhas": d.get("armadilhas", "")} for d in doms]

# visão 1: fichas
chips = '<button data-e="" aria-pressed="true">Todos</button>' + "".join(
    f'<button data-e="{k}" aria-pressed="false">{v}</button>' for k, v in NOME_EIXO.items())
fichas = "".join(f'''<button class="ficha" data-e="{d["eixo"]}" data-slug="{d["slug"]}">
<span class="pill roxo">{NOME_EIXO[d["eixo"]]}</span><span class="est est-{d["estado"][0]}">{d["estado"][1]}</span>
<h3>{e(d["rotulo"])}</h3><p>{e(d["sub"])}</p>
<span class="ficha-rodape">{len(d["perguntas"])} perguntas · {e(", ".join(d["sistemas"]))}</span></button>''' for d in dados)

# visão 2: da pergunta aos dados
sistemas = sorted({s for d in dados for s in d["sistemas"]})
col_s = "".join(f'<li data-s="{e(s)}">{e(s)}</li>' for s in sistemas)
col_c = "".join(f'<li data-slug="{d["slug"]}" data-ss="{e("|".join(d["sistemas"]))}">{e(d["rotulo"])}</li>' for d in dados)
col_p = "".join(f'<li data-slug="{d["slug"]}" data-ss="{e("|".join(d["sistemas"]))}">{e(p)}</li>' for d in dados for p in d["perguntas"])

# visão 3: o tamanho de cada fonte
NOMES = {"salic": "SALIC", "ibge": "IBGE", "mapas": "Mapas Culturais", "iphan": "Iphan", "transferegov": "TransfereGov",
         "siconfi": "Siconfi", "ibge_sidra": "IBGE SIDRA", "bbagil": "BB Ágil", "senado": "Senado", "ancine": "Ancine",
         "bacen": "Bacen", "dados_cultura": "Dados MinC", "ibram": "Ibram", "palmares": "Palmares", "siop": "SIOP",
         "tesouro_transparente": "Tesouro"}
FORA = {"metadata", "geral", "intermediate", "cultura_em_numeros", "analise_rouanet"}
fontes = sorted(((k, v) for k, v in dbt["dominios"].items() if k not in FORA), key=lambda kv: -kv[1]["modelos"])
mx = max(v["modelos"] for _, v in fontes)
bolhas = "".join(
    f'<div class="bolha" style="--d:{max(76, round(260 * math.sqrt(v["modelos"] / mx)))}px" tabindex="0" '
    f'data-tip="{e(NOMES.get(k, k))}: {v["modelos"]} tabelas · {", ".join(f"{c} {n}" for c, n in v["camadas"].items())} · {v["testes"]} verificações">'
    f'<b>{v["modelos"]}</b><span>{e(NOMES.get(k, k))}</span></div>' for k, v in fontes)
consumo = sum(dbt["dominios"].get(k, {}).get("modelos", 0) for k in ("cultura_em_numeros", "analise_rouanet"))

corpo = f'''<section class="hero" data-enter>
<div class="wrap" style="grid-template-columns:1.4fr 1fr;padding:56px 24px 64px">
<div><span class="kicker">Conjuntos de dados</span>
<h1 class="titulo">O que já temos</h1>
<p>Cada conjunto reúne as tabelas que respondem a um grupo de perguntas, com o contexto, o que foi feito e o que é preciso saber antes de citar os números. Escolha abaixo como quer explorar.</p></div>
<div class="selo"><strong>Em números</strong>{len(dados)} conjuntos descritos<br>{len(fontes)} fontes no Data Lakehouse<br>{dbt["totais"]["modelos"]} tabelas, {consumo} prontas para consumo</div>
</div></section>

<section style="padding-top:32px"><div class="wrap">
<div class="visoes" role="tablist">
<button role="tab" aria-selected="true" data-v="fichas"><b>Fichas</b><span>um cartão por conjunto, filtrável por eixo</span></button>
<button role="tab" aria-selected="false" data-v="fluxo"><b>Da pergunta aos dados</b><span>escolha uma pergunta e veja os conjuntos e sistemas que a respondem</span></button>
<button role="tab" aria-selected="false" data-v="bolhas"><b>O tamanho de cada fonte</b><span>a área de cada círculo é o número de tabelas</span></button>
</div>

<div class="visao" id="v-fichas">
<div class="diag-ctrl"><input id="busca-c" type="search" placeholder="Buscar conjunto, sistema ou pergunta" aria-label="Buscar conjunto">{chips}</div>
<div class="fichas">{fichas}</div>
</div>

<div class="visao" id="v-fluxo" hidden>
<div class="fluxo"><div><h4>Perguntas</h4><ul class="col-p">{col_p}</ul></div><div><h4>Conjuntos</h4><ul class="col-c">{col_c}</ul></div><div><h4>Sistemas</h4><ul class="col-s">{col_s}</ul></div></div>
</div>

<div class="visao" id="v-bolhas" hidden>
<div class="bolhas">{bolhas}</div>
<p class="dica-bolha" aria-live="polite">&nbsp;</p>
</div>
</div></section>

<dialog class="gaveta" id="gaveta"><button class="fecha" aria-label="Fechar">×</button><div class="gaveta-c"></div></dialog>
'''

js = '''<script>
const C = %s;
(() => {
  const vs = document.querySelectorAll('.visoes [role=tab]');
  vs.forEach(b => b.addEventListener('click', () => {
    vs.forEach(x => x.setAttribute('aria-selected', x === b));
    document.querySelectorAll('.visao').forEach(v => v.hidden = v.id !== 'v-' + b.dataset.v);
  }));
  // fichas
  const fs = [...document.querySelectorAll('.ficha')], busca = document.getElementById('busca-c');
  let eixo = '';
  const filtra = () => { const q = busca.value.trim().toLowerCase();
    fs.forEach(f => { const d = C[f.dataset.slug];
      const txt = (d.rotulo + ' ' + d.sub + ' ' + d.sistemas.join(' ') + ' ' + d.perguntas.join(' ')).toLowerCase();
      f.hidden = (eixo && f.dataset.e !== eixo) || (q && !txt.includes(q)); }); };
  busca.addEventListener('input', filtra);
  document.querySelectorAll('[data-e]:not(.ficha)').forEach(b => b.addEventListener('click', () => {
    eixo = b.dataset.e; document.querySelectorAll('button[data-e]:not(.ficha)').forEach(x => x.setAttribute('aria-pressed', x === b)); filtra(); }));
  const gav = document.getElementById('gaveta'), gc = gav.querySelector('.gaveta-c');
  const esc = s => String(s).replace(/[&<>]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));
  const p = t => t ? `<p>${esc(t).replace(/\\n(?=\\S)/g, ' ')}</p>` : '';
  fs.forEach(f => f.addEventListener('click', () => { const d = C[f.dataset.slug];
    gc.innerHTML = `<span class="est est-${d.estado[0]}">${d.estado[1]}</span><h2 class="titulo">${esc(d.rotulo)}</h2><p class="lead">${esc(d.sub)}</p>
      <h4>Por que existe</h4>${p(d.contexto)}<h4>O que faz</h4>${p(d.faz)}
      <h4>Perguntas que responde</h4><ul>${d.perguntas.map(q => `<li>${esc(q)}</li>`).join('')}</ul>
      <h4>Sistemas de origem</h4><p>${d.sistemas.map(s => `<span class="pill">${esc(s)}</span>`).join(' ')}</p>
      ${d.armadilhas ? `<div class="armadilha"><h4>Antes de citar os números</h4>${p(d.armadilhas)}</div>` : ''}`;
    gav.showModal(); }));
  gav.querySelector('.fecha').addEventListener('click', () => gav.close());
  gav.addEventListener('click', ev => { if (ev.target === gav) gav.close(); });
  // fluxo
  const ls = [...document.querySelectorAll('.col-s li')], lc = [...document.querySelectorAll('.col-c li')], lp = [...document.querySelectorAll('.col-p li')];
  const fluxo = document.querySelector('.fluxo');
  const acende = (slugs, sis, perg) => { fluxo.classList.toggle('foco', !!slugs);
    lc.forEach(l => l.classList.toggle('on', !!slugs && slugs.has(l.dataset.slug)));
    lp.forEach(l => l.classList.toggle('on', perg ? l === perg : !!slugs && slugs.has(l.dataset.slug)));
    ls.forEach(l => l.classList.toggle('on', !!sis && sis.has(l.dataset.s))); };
  let fixo = null;
  const porSis = l => { const s = l.dataset.s; const sl = new Set(lc.filter(c => c.dataset.ss.split('|').includes(s)).map(c => c.dataset.slug)); acende(sl, new Set([s])); };
  const porConj = l => acende(new Set([l.dataset.slug]), new Set(l.dataset.ss.split('|')));
  ls.forEach(l => { l.tabIndex = 0; l.addEventListener('mouseenter', () => fixo || porSis(l)); l.addEventListener('click', () => { fixo = fixo === l ? null : l; fixo ? porSis(l) : acende(); }); });
  const porPerg = l => acende(new Set([l.dataset.slug]), new Set(l.dataset.ss.split('|')), l);
  lp.forEach(l => { l.tabIndex = 0; l.addEventListener('mouseenter', () => fixo || porPerg(l)); l.addEventListener('click', () => { fixo = fixo === l ? null : l; fixo ? porPerg(l) : acende(); }); });
  lc.forEach(l => { l.tabIndex = 0; l.addEventListener('mouseenter', () => fixo || porConj(l)); l.addEventListener('click', () => { fixo = fixo === l ? null : l; fixo ? porConj(l) : acende(); }); });
  fluxo.addEventListener('mouseleave', () => fixo || acende());
  // bolhas
  const dica = document.querySelector('.dica-bolha');
  document.querySelectorAll('.bolha').forEach(b => ['mouseenter', 'focus'].forEach(ev => b.addEventListener(ev, () => dica.textContent = b.dataset.tip)));
})();
</script>
</body>
</html>
''' % json.dumps({d["slug"]: d for d in dados}, ensure_ascii=False).replace("</", "<\\/")

(aqui / "conjuntos.html").write_text(topo + corpo + rodape + js)
print("conjuntos.html:", len(dados), "conjuntos,", len(fontes), "fontes")

"""Gera eixos.html do mock. Texto dos eixos: página "Plano Nacional de Cultura" do Notion (MinC);
situação dos dados: página "Atualizações" do GT Cultura em Números, de 24/11/2026."""
import html
from pathlib import Path

aqui = Path(__file__).parent
base = (aqui / "diagnostico.html").read_text()
topo = base[: base.index('<section class="hero"')]
topo = topo.replace('<a class="ativo" href="diagnostico.html">', '<a href="diagnostico.html">').replace('<a href="eixos.html">Eixos do PNC</a>', '<a class="ativo" href="eixos.html">Eixos do PNC</a>')
rodape = base[base.index('<footer class="rodape">') : base.index("<script>")]
e = html.escape

# (nome, objetivos, estado, rótulo do estado, foco, dados)
EIXOS = [
 ("Gestão e Participação Social",
  ["Consolidar o Sistema Nacional de Cultura e sua efetivação nos territórios, com financiamento contínuo e descentralizado, formação continuada para gestores, servidores e conselheiros, informações e indicadores estruturados, transparência e participação social ampla e diversa."],
  "ok", "Indicadores publicados", "Gestão municipal e estadual da cultura, Sistema Nacional de Cultura e orçamento.", "MUNIC e ESTADIC (IBGE), adesão ao SNC, SICONFI. 60 tabelas prontas para consumo."),
 ("Fomento à Cultura",
  ["Reduzir as desigualdades e equilibrar o investimento público no acesso ao fomento às artes e à cultura, observadas a distribuição equitativa dos recursos em todo o território nacional e a desconcentração territorial, com atenção ao fator amazônico, às ações afirmativas e reparatórias, à simplificação de acesso e à garantia de acessibilidade cultural."],
  "ok", "Indicadores publicados", "Metas 2, 3 e 5: chegada do recurso, cotas e primeiro acesso.", "TransfereGov, BB Ágil, SALIC e Ancine. 14 tabelas prontas para consumo; Meta 2 em revisão."),
 ("Patrimônio e Memória",
  ["Democratizar a política de patrimônio e memória, com políticas afirmativas, formativas e reparatórias, assegurando a salvaguarda de expressões, ofícios, saberes, acervos, bens culturais, artísticos e naturais, com a desburocratização de processos e a ampliação da participação social, da cidadania cultural e do acesso à produção, reprodução e fruição nos territórios."],
  "parcial", "Dados coletados", "Patrimônio, memória e território.", "Senado, Fundação Palmares, Tainacan e bases territoriais do IBGE. Indicadores a construir."),
 ("Formação",
  ["Universalizar a presença das artes, da cultura e da memória nos currículos, conteúdos e iniciativas pedagógicas do ensino infantil, fundamental, médio, técnico e superior, de modo diverso, acessível e criativo.",
   "Reconhecer e valorizar mestres e mestras, agentes, organizações culturais e comunidades como produtores, guardiões e transmissores de conhecimento e aprendizagem."],
  "parcial", "Dados coletados", "Cultura no ensino formal.", "Censo Escolar do INEP, de 1995 a 2025. Indicadores a construir."),
 ("Infraestrutura, Equipamentos e Espaços Culturais",
  ["Ampliar e desconcentrar equipamentos e espaços culturais acessíveis, sustentáveis e adequados aos contextos locais, com prioridade a territórios periféricos ou vulnerabilizados.",
   "Aprimorar a gestão, assegurar a manutenção e ampliar a ocupação dos equipamentos e espaços culturais pela população, com programação cultural diversa, democrática e acessível."],
  "parcial", "Dados coletados", "Equipamentos e espaços culturais.", "Salas de exibição da Ancine, CNEFE 2022, Ibram e SIDRA (IBGE). Indicadores a construir."),
 ("Economia Criativa, Economia Solidária, Proteção Social, Emprego, Trabalho, Renda",
  ["Potencializar a participação do campo cultural na economia criativa brasileira na economia nacional e internacional, fortalecendo indústrias, empreendimentos, arranjos criativos, e modelos solidários.",
   "Promover a geração de emprego, renda e a formalização de empreendimentos, organizações, e trabalhadores da cultura, com efetivação dos direitos trabalhistas, sociais e previdenciários, com reconhecimento de atividades e ocupações artísticas e culturais."],
  "espera", "Aguarda acesso", "Trabalho e economia criativa.", "Depende do acesso à RAIS. A hierarquia urbana do IBGE (REGIC) já está disponível."),
 ("Cultura, Bem Viver e Ação Climática",
  ["Proteger, valorizar e fomentar culturas e conhecimentos dos povos e comunidades tradicionais, povos indígenas e comunidades de matriz africana, como estratégia de resiliência, promoção do bem viver e ação climática.",
   "Promover a adaptação, mitigação e recuperação do setor cultural diante dos impactos de desastres e emergências ambientais e sanitárias, em articulação com agentes, grupos, comunidades e espaços culturais."],
  "inicio", "Escopo em definição", "Cultura e clima.", "Fontes a definir com o GT Cultura em Números."),
 ("Cultura Digital e Direitos Digitais",
  ["Promover uma cultura digital democrática, incentivando as diversas linguagens artísticas e expressões digitais, a inovação, o pensamento crítico, o letramento digital, as tecnologias livres e acessíveis e as redes colaborativas.",
   "Assegurar e proteger os direitos de autores, artistas e titulares de direitos autorais e conexos no contexto do ambiente digital e da inteligência artificial, com políticas reparatórias de acesso a grupos historicamente vulnerabilizados."],
  "inicio", "Escopo em definição", "Cultura digital.", "Fontes em levantamento."),
]
TRANSV = ["Território", "Acessibilidade", "Interseccionalidade", "Intersetorialidade", "Culturas indígenas e afro-brasileiras", "Intergeracionalidade"]

indice = "".join(f'<a href="#e{i}"><b>{i:02d}</b><strong>{e(n)}</strong><span class="est est-{s}">{e(r)}</span></a>' for i, (n, _, s, r, _, _) in enumerate(EIXOS, 1))
blocos = "".join(f'''<article class="eixo-bloco" id="e{i}">
<div class="eixo-num">{i:02d}</div>
<div><h2 class="titulo">{e(n)}</h2>
<span class="est est-{s}">{e(r)}</span>
<h3>O que o PNC propõe</h3>{"".join(f"<p>{e(o)}</p>" for o in objs)}</div>
<aside class="card"><h3>No Data Lakehouse</h3><p><b>Foco</b> {e(f)}</p><p><b>Dados</b> {e(d)}</p></aside>
</article>''' for i, (n, objs, s, r, f, d) in enumerate(EIXOS, 1))

corpo = f'''<section class="hero" data-enter>
<div class="wrap" style="grid-template-columns:1.4fr 1fr;padding:56px 24px 64px">
<div><span class="kicker">Plano Nacional de Cultura</span>
<h1 class="titulo">Os 8 eixos do PNC</h1>
<p>O novo Plano Nacional de Cultura organiza as políticas culturais em oito eixos estratégicos, construídos num processo de participação social territorial e digital. Cada eixo traz o que o plano propõe e o que o Data Lakehouse do MinC já tem para acompanhá-lo.</p></div>
<div class="selo"><strong>Atravessam todos os eixos</strong>{" · ".join(TRANSV)}</div>
</div></section>

<section class="peach" style="padding:36px 0"><div class="wrap"><div class="rota rota-eixos">{indice}</div></div></section>

<section style="padding-top:24px"><div class="wrap">{blocos}
<p class="fonte-dado" style="margin-top:40px">Texto dos eixos: novo Plano Nacional de Cultura. Situação dos dados: acompanhamento do GT Cultura em Números em 24/11/2026.</p>
</div></section>
'''
(aqui / "eixos.html").write_text(topo + corpo + rodape + "</body>\n</html>\n")
print("eixos.html")

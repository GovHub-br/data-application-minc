"""Gera eixos.html. Texto dos eixos: página "Plano Nacional de Cultura" do Notion (MinC);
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
  "ok", "Indicadores publicados", "Chegada do recurso, cotas e primeiro acesso.", "TransfereGov, BB Ágil, SALIC e Ancine. 14 tabelas prontas para consumo; valor da PNAB em revisão."),
 ("Patrimônio e Memória",
  ["Democratizar a política de patrimônio e memória, com políticas afirmativas, formativas e reparatórias, assegurando a salvaguarda de expressões, ofícios, saberes, acervos, bens culturais, artísticos e naturais, com a desburocratização de processos e a ampliação da participação social, da cidadania cultural e do acesso à produção, reprodução e fruição nos territórios."],
  "parcial", "Dados coletados", "Patrimônio, memória e território.", "Senado, Fundação Palmares, Tainacan e bases territoriais do IBGE. Indicadores a construir."),
 ("Formação",
  ["Universalizar a presença das artes, da cultura e da memória nos currículos, conteúdos e iniciativas pedagógicas do ensino infantil, fundamental, médio, técnico e superior, de modo diverso, acessível e criativo.",
   "Reconhecer e valorizar mestres e mestras, agentes, organizações culturais e comunidades como produtores, guardiões e transmissores de conhecimento e aprendizagem."],
  "parcial", "Dados coletados", "Cultura no ensino formal.", "Censo Escolar do INEP, de 1995 a 2025, carregado e ainda sem tratamento no dbt. Indicadores a construir."),
 ("Infraestrutura, Equipamentos e Espaços Culturais",
  ["Ampliar e desconcentrar equipamentos e espaços culturais acessíveis, sustentáveis e adequados aos contextos locais, com prioridade a territórios periféricos ou vulnerabilizados.",
   "Aprimorar a gestão, assegurar a manutenção e ampliar a ocupação dos equipamentos e espaços culturais pela população, com programação cultural diversa, democrática e acessível."],
  "parcial", "Dados coletados", "Equipamentos e espaços culturais.", "Salas de exibição da Ancine, CNEFE 2022, museus do Ibram, bibliotecas do SNBP, SIDRA e os equipamentos da MUNIC. Indicadores a construir."),
 ("Economia Criativa, Economia Solidária, Proteção Social, Emprego, Trabalho, Renda",
  ["Potencializar a participação do campo cultural na economia criativa brasileira na economia nacional e internacional, fortalecendo indústrias, empreendimentos, arranjos criativos, e modelos solidários.",
   "Promover a geração de emprego, renda e a formalização de empreendimentos, organizações, e trabalhadores da cultura, com efetivação dos direitos trabalhistas, sociais e previdenciários, com reconhecimento de atividades e ocupações artísticas e culturais."],
  "espera", "Aguarda acesso", "Trabalho e economia criativa.", "Depende do acesso à RAIS. A hierarquia urbana do IBGE (REGIC) já está disponível."),
 ("Cultura, Bem Viver e Ação Climática",
  ["Proteger, valorizar e fomentar culturas e conhecimentos dos povos e comunidades tradicionais, povos indígenas e comunidades de matriz africana, como estratégia de resiliência, promoção do bem viver e ação climática.",
   "Promover a adaptação, mitigação e recuperação do setor cultural diante dos impactos de desastres e emergências ambientais e sanitárias, em articulação com agentes, grupos, comunidades e espaços culturais."],
  "inicio", "Escopo em definição", "Cultura e clima.", "Comunidades quilombolas certificadas da Palmares. As demais fontes ainda serão definidas com o GT Cultura em Números."),
 ("Cultura Digital e Direitos Digitais",
  ["Promover uma cultura digital democrática, incentivando as diversas linguagens artísticas e expressões digitais, a inovação, o pensamento crítico, o letramento digital, as tecnologias livres e acessíveis e as redes colaborativas.",
   "Assegurar e proteger os direitos de autores, artistas e titulares de direitos autorais e conexos no contexto do ambiente digital e da inteligência artificial, com políticas reparatórias de acesso a grupos historicamente vulnerabilizados."],
  "parcial", "Dados coletados", "Cultura digital.", "Mapas Culturais, com 59 tabelas, e os acervos Tainacan do Iphan e do Ibram. Indicadores a construir."),
]

# Mapeamento por meta (Google Docs "Mapeamentos - PNC", exportado em 02/12/2026 para mapeamentos-pnc.txt).
# O Eixo 2 não está nesse documento: o mapeamento dele é o Anexo II do 3º relatório.
import re
SEC = re.compile(r'^(Indicadores? da [Mm]eta(?: \d)?|Política ?/ ?[Pp]rograma relacionado|Camada [Nn]ormativa|Perguntas(?: orientadoras)?|Informações necessárias|Fontes|Observaç(?:ão|ões))\s*:?\s*(.*)$')
def mapeamento():
    eixos, eixo, meta, sec, obj = {}, None, None, None, None
    for l in (aqui / "mapeamentos-pnc.txt").read_text().splitlines():
        l = l.strip()
        m = re.match(r'=== TAB Eixo (\d)', l)
        if m:
            eixo = eixos.setdefault(int(m.group(1)), []); meta = sec = obj = None; continue
        if l.startswith('=== TAB'):
            eixo = None; continue
        if eixo is None or not l:
            continue
        # no documento, "Objetivo 2" às vezes aparece no meio da última meta do objetivo 1
        if l.startswith('Objetivo'):
            obj = l.split(':', 1)[1].strip() if ':' in l else ''; continue
        if obj == '' and not l.startswith('##'):
            obj = l; continue
        if l.startswith('## Meta'):
            meta = {'obj': obj, 'texto': '', 'sec': {}}; eixo.append(meta); sec = None; continue
        if meta is None:
            continue
        m = SEC.match(l)
        if m:
            nome = m.group(1)
            sec = ('Indicadores' if nome.startswith('Indicador') else 'Política' if nome.startswith('Política')
                   else 'Perguntas' if nome.startswith('Perguntas') else 'Observações' if nome.startswith('Observa') else nome.capitalize())
            meta['sec'].setdefault(sec, [])
            if m.group(2):
                meta['sec'][sec].append(m.group(2))
            continue
        if sec == 'Indicadores' and (l.endswith('?') or l.startswith('Recortes')):
            sec = 'Perguntas'; meta['sec'].setdefault(sec, [])  # metas sem o título "Perguntas"
        if sec is None:
            meta['texto'] += (' ' if meta['texto'] else '') + l
        else:
            meta['sec'][sec].append(l)
    return eixos
MAPA = mapeamento()

def metas_html(n):
    ms = MAPA.get(n)
    if not ms:
        return ''
    itens = []
    for k, m in enumerate(ms, 1):
        sec = m['sec']
        perg = []
        for q in sec.get('Perguntas', []):
            if q.startswith('Recortes'):
                if perg: perg[-1] += f'<small>{e(q)}</small>'
            elif not q.startswith('*'):
                perg.append(e(q))
        lista = lambda xs: '<ul>' + ''.join(f'<li>{x}</li>' for x in xs) + '</ul>'
        partes = []
        if sec.get('Indicadores'): partes.append('<h5>Indicadores</h5>' + lista([e(x) for x in sec['Indicadores'] if x]))
        if sec.get('Política'): partes.append('<h5>Política ou programa</h5><p>' + e(' '.join(sec['Política'])) + '</p>')
        if perg: partes.append('<h5>Perguntas</h5>' + lista(perg))
        if sec.get('Fontes'): partes.append('<h5>Fontes</h5>' + lista([e(x) for x in sec['Fontes']]))
        if sec.get('Observações'): partes.append('<h5>O que ainda precisa ser definido</h5>' + lista([e(x) for x in sec['Observações']]))
        itens.append(f'<details class="meta-d"><summary><span class="meta-k">Meta {k}</span>{e(m["texto"])}</summary><div class="meta-c">{"".join(partes)}</div></details>')
    return f'<h3>Metas em discussão ({len(ms)})</h3><p class="fonte-dado">Propostas de trabalho do novo PNC, ainda não pactuadas. Orientam o mapeamento das fontes; não são o referencial de acompanhamento.</p>' + ''.join(itens)


# Storytelling por eixo: pergunta, onde o dado está, o que trava, próximo capítulo.
# Fontes: Mapeamentos - PNC (perguntas e fontes), Anexo III do 4º relatório (lacunas e direcionamentos)
# e acompanhamento do GT de 24/11/2026 (o que já está no Data Lakehouse).
HIST = {
1: ["Quantos gestores, servidores e conselheiros de cultura passaram por formação continuada? E em quantos estados e municípios o Sistema Nacional de Cultura existe de verdade, com conselho, plano e fundo funcionando?",
    "A adesão e os componentes moram na Plataforma SNC; a formação, na ESCULT; a série histórica, na MUNIC e na ESTADIC do IBGE; o número de gestores e conselheiros, no PNCC, em fase de ingestão. No Data Lakehouse, MUNIC, ESTADIC, adesão ao SNC e Siconfi já viraram 60 tabelas prontas para consumo.",
    "Ter um conselho no papel não quer dizer que ele se reúna. Ainda falta o critério que separa um componente institucionalizado de um que de fato funciona.",
    "Trazer a Plataforma SNC e harmonizar o painel de 2026 com a série da MUNIC. O Siconfi já é usado como referência do financiamento, lembrando que ele não separa o fomento direto."],
2: ["O dinheiro do fomento chegou a quem precisava? Quanto da PNAB, da Lei Paulo Gustavo e da Rouanet foi pago a pessoas negras, indígenas, com deficiência e de territórios vulnerabilizados, e quantas pessoas receberam pela primeira vez?",
    "A PNAB passa pelo TransfereGov, pelo CultBR e pelas contas do BB Gestão Ágil; a Rouanet, pelo SALIC. O perfil de quem recebeu pela Lei Paulo Gustavo vem do BB Gestão Ágil, enriquecido com bases do Conecta gov.br. É o eixo mais adiantado, com 14 tabelas prontas e resultados de cotas e primeiro acesso.",
    "Repasse não é pagamento. E território vulnerabilizado e primeiro acesso ainda não têm definição oficial.",
    "Medir o primeiro acesso cruzando CPF e CNPJ entre as bases oficiais, como combinado com a SGE, e fechar o acompanhamento do valor da PNAB."],
3: ["Quantos mestres e mestras da cultura recebem fomento, e onde vivem? Culturas indígenas, de matriz africana e tradicionais estão nos instrumentos que protegem o patrimônio?",
    "Nas bases do IPHAN, da Fundação Palmares, do Ibram e do Arquivo Nacional, e na MUNIC e na ESTADIC. No Data Lakehouse já chegaram Senado, Palmares, Tainacan e as bases territoriais do IBGE.",
    "Não existe um cadastro do universo de mestres e mestras, nem uma classificação dos bens ligados a povos tradicionais. Sem isso, qualquer percentual fica sem denominador.",
    "Tratar as bases do Iphan que já chegaram e definir com o Ministério os critérios de classificação antes de calcular qualquer indicador."],
4: ["Quantas escolas oferecem Artes de verdade, com carga horária e professor da área? E quantos mestres e mestras da cultura têm o notório saber reconhecido para ensinar?",
    "No Censo Escolar e no Censo da Educação Superior do Inep, já no Data Lakehouse de 1995 a 2025, e nos cadastros da SCDC e da ESCULT.",
    "Carga horária e formação dos docentes de Artes não aparecem nas bases abertas, e o dado individual só pode ser cruzado em sala segura.",
    "Tratar no dbt o Censo Escolar, testar a consulta automatizada ao SEDAP+ e trazer a base da ESCULT."],
5: ["Quantos teatros, museus, bibliotecas, cinemas e centros culturais estão abertos em cada faixa de município? Eles são acessíveis? E quem os frequenta, especialmente nas classes D e E?",
    "Espalhado por muitos cadastros, do Ibram, da SEFLI, da Ancine, do CNEFE, da SEEC, da Funarte e do Cultura Viva. Salas da Ancine, CNEFE, museus do Ibram, bibliotecas do SNBP e SIDRA já estão no Data Lakehouse.",
    "O que é um equipamento em funcionamento? Sem esse critério, um museu fechado conta igual a um aberto, e o mesmo espaço aparece em vários cadastros.",
    "Começar pela BiblioBR e caminhar para um cadastro único e georreferenciado, como proposto no Datathon."],
6: ["Quanto a economia criativa pesa no PIB, e quanto ganha quem trabalha com cultura, com ou sem carteira assinada?",
    "Na RAIS e no Caged para o emprego formal, no CNPJ para os microempreendedores, e na PNAD Contínua e no Sistema de Informações e Indicadores Culturais do IBGE para a informalidade e o valor adicionado. A hierarquia urbana do IBGE (REGIC) já está disponível.",
    "A RAIS está retida desde setembro por questões de proteção de dados, e a informalidade não tem escala municipal.",
    "Avaliar com o Ministério do Trabalho o envio da RAIS já tratada e fechar as metas do eixo."],
7: ["O fomento chega aos territórios de povos e comunidades tradicionais e às áreas de maior risco climático? Quanto o setor cultural emite, e quantos espaços estão preparados para eventos extremos?",
    "As comunidades quilombolas da Palmares já estão no Data Lakehouse. O resto está em bases que quase nunca conversam com a cultura, como FUNAI, ICMBio, MJSP, AdaptaBrasil, CEMADEN, MapBiomas e SIRENE, além do cadastro de Pontos de Cultura.",
    "Ninguém mede as emissões do setor cultural, e os estados e municípios não registram protocolos de risco climático. O escopo do eixo ainda está sendo fechado.",
    "Começar pelo diagnóstico de vulnerabilidade cultural e climática proposto no Datathon, cruzando fomento, territórios tradicionais e risco."],
8: ["Quanto da cultura brasileira está acessível em plataformas livres? Quantos acervos públicos já podem ser vistos online? E quantos autores recebem pelo uso digital de suas obras?",
    "O Mapas Culturais e os acervos Tainacan já estão no Data Lakehouse. Faltam o Tela Brasil, a BN Digital e a pesquisa TIC Cultura. Para direitos autorais, no ECAD e nos relatórios das plataformas.",
    "Acervo digitalizado não é acervo disponível. E os dados de acesso e de remuneração estão em plataformas privadas.",
    "Usar o Mapas Culturais, que já está no Data Lakehouse, e levantar o que existe sobre cultura digital antes de calcular indicadores."],
}
CAPS = ["A pergunta", "Onde o dado está", "O que trava", "O próximo capítulo"]
def historia(i, objs):
    caps = [("Objetivo do eixo", "".join(f"<p>{e(o)}</p>" for o in objs))] + [(c, f"<p>{e(t)}</p>") for c, t in zip(CAPS, HIST[i])]
    return '<ol class="historia">' + "".join(f'<li class="cap cap-{k}"><span class="cap-k">{k + 1:02d} · {c}</span>{t}</li>' for k, (c, t) in enumerate(caps)) + '</ol>'

TRANSV = ["Território", "Acessibilidade", "Interseccionalidade", "Intersetorialidade", "Culturas indígenas e afro-brasileiras", "Intergeracionalidade"]

indice = "".join(f'<a href="#e{i}"><b>{i:02d}</b><strong>{e(n)}</strong><span class="est est-{s}">{e(r)}</span></a>' for i, (n, _, s, r, _, _) in enumerate(EIXOS, 1))
blocos = "".join(f'''<article class="eixo-bloco" id="e{i}">
<div class="eixo-num">{i:02d}</div>
<div><h2 class="titulo">{e(n)}</h2>
<span class="est est-{s}">{e(r)}</span>
{historia(i, objs)}</div>
<aside class="card"><h3>No Data Lakehouse</h3><p><b>Foco</b> {e(f)}</p><p><b>Dados</b> {e(d)}</p></aside>
<div class="metas-eixo">{metas_html(i) or ('<h3>Metas em discussão</h3><p class="fonte-dado">As metas do Eixo 2 ainda não foram pactuadas. O mapeamento por meta do Eixo 2 está no <a class="sublinha" href="documentos.html#mapeamento">Mapeamento de Dados do Eixo 2</a>, anexo do 3º relatório, e no <a class="sublinha" href="diagnostico.html">Diagnóstico</a>.</p>' if i == 2 else '')}</div>
</article>''' for i, (n, objs, s, r, f, d) in enumerate(EIXOS, 1))

corpo = f'''<section class="hero" data-enter>
<div class="wrap" style="grid-template-columns:1.4fr 1fr;padding:56px 24px 64px">
<div><span class="kicker">Plano Nacional de Cultura</span>
<h1 class="titulo">Os 8 eixos do PNC</h1>
<p>O novo Plano Nacional de Cultura organiza as políticas culturais em oito eixos estratégicos, construídos num processo de participação social territorial e digital. Aqui, cada eixo conta o seu objetivo, o que se quer saber e o que o Data Lakehouse do MinC já consegue responder.</p></div>
<div class="selo"><strong>Atravessam todos os eixos</strong>{" · ".join(TRANSV)}</div>
</div></section>

<section class="peach" style="padding:36px 0"><div class="wrap"><div class="rota rota-eixos">{indice}</div></div></section>

<section style="padding-top:24px"><div class="wrap">{blocos}
<div class="card" style="margin-top:40px"><h3>Como ler o mapeamento</h3><p>O mapeamento é um primeiro passo. As fontes indicadas são referências preliminares, e as informações necessárias dizem o que o monitoramento precisa, não o que as bases já têm. Antes de calcular qualquer indicador, ainda é preciso ver se cada fonte está disponível, atualizada e com cobertura suficiente. As metas são versões de trabalho do novo PNC e ainda não foram pactuadas nem publicadas.</p></div>
<p class="fonte-dado" style="margin-top:24px">Texto dos eixos: novo Plano Nacional de Cultura. Metas: mapeamento por meta do PNC (versões de trabalho). Situação dos dados: acompanhamento do GT Cultura em Números em 24/11/2026.</p>
</div></section>
'''
JS = ""
(aqui / "eixos.html").write_text(topo + corpo + rodape + JS + "</body>\n</html>\n")
print("eixos.html")

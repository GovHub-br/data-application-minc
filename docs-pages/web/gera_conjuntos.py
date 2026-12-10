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
NOME_EIXO = {"1": "Eixo 1", "2": "Eixo 2", "3": "Eixo 3", "4": "Eixo 4", "5": "Eixo 5", "8": "Eixo 8", "T": "Transversal"}
def estado(d):
    if d.get("meta"): return ("ok", "Com resultado")
    if d.get("sem_modelos"): return ("inicio", "Carregado, sem tabela de uso")
    return ("parcial", "Tratado, indicador a construir")

dados = [{"slug": d["slug"], "rotulo": d["rotulo"], "sub": d.get("subtitulo", ""), "eixo": EIXO.get(d["slug"], "T"),
          "estado": estado(d), "contexto": d.get("contexto", ""), "faz": d.get("o_que_faz", ""),
          "perguntas": d.get("perguntas", []), "sistemas": d.get("sistemas", []), "armadilhas": d.get("armadilhas", "")} for d in doms]

# Fontes já no Data Lakehouse que ainda não têm curadoria no dominios.yml. Entram como ficha
# mínima, com o que a DAG faz e LACUNA no resto, até ganharem texto próprio no dominios.yml.
# (slug, rótulo, subtítulo, eixo, domínio no dbt.json, sistemas, o que a DAG carrega)
SEM_CURADORIA = [
 ("munic_estadic", "MUNIC e ESTADIC", "Perfil da gestão municipal e estadual, inclusive da cultura", "1", "tratado", ["IBGE"],
  "Carrega as bases da MUNIC e da ESTADIC do IBGE, uma tabela por aba e edição."),
 ("siconfi", "Finanças dos entes (Siconfi)", "Despesa de estados e municípios, inclusive a Função 13, Cultura", "1", "siconfi", ["Siconfi"],
  "Carrega o raw do Siconfi no MinIO e dele a Bronze, pelo Trino."),
 ("siop", "Execução orçamentária federal (SIOP)", "O orçamento federal executado, por exercício", "1", "siop", ["SIOP"],
  "Carrega a execução orçamentária federal do SIOP, por exercício."),
 ("salic", "Projetos da Lei Rouanet (SALIC)", "Os bancos do SALIC, da proposta à prestação de contas", "2", "salic", ["SALIC"],
  "Carrega os bancos do SALIC na Bronze usando o Trino como motor de cópia."),
 ("transferegov", "PNAB e LPG no TransfereGov", "Programas, planos de ação, metas, contas, movimentações e relatórios de gestão", "2", "transferegov", ["TransfereGov"],
  "Carrega da API do TransfereGov Fundo a Fundo os programas, planos de ação, metas e dados bancários dos planos, as movimentações financeiras, os relatórios de gestão e as tabelas dos anexos da LPG e da PNAB."),
 ("bbagil", "Contas da PNAB e da LPG (BB Gestão Ágil)", "Movimentação das contas dos entes no Banco do Brasil", "2", "bbagil", ["BB Ágil"],
  "Extração financeira do BB Gestão Ágil (BSC/SERPRO). As tabelas de pagamento ficam desligadas até a extração ir para produção."),
 ("censo_escolar", "Censo Escolar (Inep)", "Escolas, turmas e matrículas da educação básica", "4", None, ["Inep"],
  "Carrega o Censo Escolar do Inep, de 1995 a 2025. Ainda sem tratamento no dbt."),
 ("ibge_sidra", "Agregados do IBGE (SIDRA)", "Tabelas de pesquisas do IBGE consultadas pelo SIDRA", "5", "ibge_sidra", ["IBGE"],
  "Carrega agregados de pesquisas do IBGE (ibge_agregados_dag)."),
 ("mapas", "Mapas Culturais", "Agentes, espaços, eventos e projetos cadastrados na plataforma", "8", "mapas", ["Mapas Culturais"],
  "Carrega os schemas do Mapas Culturais na Bronze usando o Trino como motor de cópia."),
 ("tesouro", "Receita corrente líquida (Tesouro)", "Séries do Tesouro Transparente, como a RCL anual da União desde 2000", "T", "tesouro_transparente", ["Tesouro Transparente"],
  "Carrega CSVs do Tesouro Transparente, como a RCL anual da União desde 2000."),
 ("bacen", "Séries do Banco Central (SGS)", "Indicadores econômicos do Sistema Gerenciador de Séries", "T", "bacen", ["Bacen"],
  "Carrega séries do SGS do Banco Central."),
]
LACUNA = "LACUNA: esta fonte ainda não tem ficha curada no dominios.yml."
for slug, rot, sub, eixo, dom, sis, faz in SEM_CURADORIA:
    # "tratado": tem modelos no dbt, mas espalhados em mais de um domínio (MUNIC e ESTADIC vão às golds do Eixo 1)
    n = dbt["dominios"].get(dom, {}).get("modelos", 0) if dom else 0
    est = (("parcial", "Tratado, ficha a curar") if dom == "tratado" else
           ("parcial", f"{n} tabelas, ficha a curar") if n else ("inicio", "Carregado, sem tabela de uso"))
    dados.append({"slug": slug, "rotulo": rot, "sub": sub, "eixo": eixo, "estado": est, "contexto": LACUNA,
                  "faz": faz, "perguntas": [], "sistemas": sis, "armadilhas": ""})
# Camada que responde cada pergunta (conferido contra dbt/minc/models/data_products na main, 10/12/2026).
# Pergunta curada no dominios.yml -> golds que a respondem. Ausente = não tem gold.
GOLD_DAS_CURADAS = {
 "Que percentual dos recursos foi para agentes de cada cota?": ["eixo2_meta3_distribuicao_cotas_lpg", "eixo2_meta3_distribuicao_cotas_pnab"],
 "A reserva legal foi cumprida em cada programa?": ["eixo2_meta3_distribuicao_cotas_lpg", "eixo2_meta3_distribuicao_cotas_pnab"],
 "De quantos pagamentos a gente sabe o perfil de quem recebeu?": ["eixo2_meta3_cobertura_pagamento"],
 "Que parcela do total está datada com confiança?": ["eixo2_meta3_cobertura_pagamento"],
 "Que percentual dos agentes atendidos em cada ano era de primeiro acesso?": ["eixo2_meta5_primeiro_acesso_anual"],
 "Quantos novos entrantes a Rouanet recebeu ao longo dos anos?": ["eixo2_meta5_primeiro_acesso_anual"],
 "Quantos novos entrantes vieram pela LAB, pela LPG e pela PNAB?": ["eixo2_meta5_primeiro_acesso_anual"],
 "Quem entrou pelo fomento direto depois chegou a captar pela Rouanet?": ["eixo2_meta5_trajetoria_fomento_direto_rouanet", "eixo2_meta5_conversao_direto_rouanet_coorte"],
 "Quais estados e municípios aderiram ao SNC, e em que situação está cada adesão?": ["eixo1_snc_painel_municipio"],
 "Quais têm lei do sistema, órgão gestor, conselho, fundo e plano de cultura?": ["eixo1_snc_componente_ente"],
}
# Conjunto sem gold: a camada mais tratada que existe hoje.
SEM_GOLD = {"senado": "bronze"}
# Perguntas que as demais golds respondem: (conjunto, pergunta, golds, desligada)
PERGUNTAS_GOLD = [
 ("snc", "Como a situação de adesão ao SNC se distribui entre as regiões?", ["eixo1_snc_adesao_regiao"], False),
 ("snc", "Quantos municípios aderiram ao SNC em cada região, e que cobertura isso dá?", ["eixo1_snc_adesao_regiao_total"], False),
 ("snc", "Qual a taxa de adesão ao SNC por porte do município?", ["eixo1_snc_adesao_porte"], False),
 ("snc", "A adesão ao SNC muda com a faixa de IDH do município?", ["eixo1_snc_adesao_idh"], False),
 ("snc", "Quantas adesões novas ao SNC houve a cada ano desde 2012, e qual o acumulado?", ["eixo1_snc_evolucao_adesao"], False),
 ("snc", "Em que situação estão o conselho, o fundo e o plano de cultura dos municípios?", ["eixo1_snc_situacao_tripe"], False),
 ("snc", "Quantos municípios têm conselho, fundo e plano concluídos, e os três juntos, em cada região?", ["eixo1_snc_tripe_regiao"], False),
 ("snc", "Quantos municípios têm o tripé completo em cada faixa populacional?", ["eixo1_snc_tripe_completo_porte"], False),
 ("snc", "Entre os entes que aderiram, quantos têm conselho, plano, fundo, lei do sistema e CPF completo?", ["eixo1_snc_componentes_adesao"], False),
 ("snc", "Quantos conselhos, fundos e planos municipais de cultura foram criados a cada ano?", ["eixo1_snc_componente_criado_ano"], False),
 ("snc", "Qual a natureza e a paridade dos conselhos municipais de cultura?", ["eixo1_snc_natureza_paridade_conselho"], False),
 ("snc", "Qual o perfil dos conselhos municipais de cultura instituídos por lei?", ["eixo1_snc_perfil_conselho"], False),
 ("snc", "Qual o perfil do órgão gestor de cultura em cada faixa populacional?", ["eixo1_snc_orgao_gestor_porte"], False),
 ("snc", "Entre os municípios com plano de cultura concluído, quantos definiram metas, por região?", ["eixo1_snc_metas_plano_regiao"], False),
 ("munic_estadic", "Como a gestão municipal de cultura mudou em cada município, edição a edição da MUNIC?", ["eixo1_munic_painel_municipio"], False),
 ("munic_estadic", "Quantos municípios têm plano, conselho e fundo de cultura em cada edição da MUNIC?", ["eixo1_munic_tripe"], False),
 ("munic_estadic", "Que proporção dos municípios de cada UF tinha o tripé completo em 2021?", ["eixo1_munic_tripe_uf"], False),
 ("munic_estadic", "O tripé completo muda com o porte do município?", ["eixo1_munic_porte_tripe"], False),
 ("munic_estadic", "Que tipo de órgão cuida da cultura nos municípios?", ["eixo1_munic_orgao_gestor"], False),
 ("munic_estadic", "Qual o perfil do gestor municipal de cultura por sexo, cor ou raça, escolaridade e idade?", ["eixo1_munic_sexo_gestor", "eixo1_munic_raca_gestor", "eixo1_munic_sexo_raca_gestor", "eixo1_munic_escolaridade_gestor", "eixo1_munic_faixa_etaria_gestor"], False),
 ("munic_estadic", "A escolaridade do gestor muda entre municípios com e sem tripé completo?", ["eixo1_munic_escolaridade_tripe"], False),
 ("munic_estadic", "Quanto do orçamento municipal da cultura foi executado em 2021?", ["eixo1_munic_execucao_orcamentaria"], False),
 ("munic_estadic", "Quantos municípios têm biblioteca pública, museu, teatro e cinema?", ["eixo1_munic_equipamento"], False),
 ("munic_estadic", "Quantos municípios têm lei e conselho de patrimônio cultural?", ["eixo1_munic_patrimonio"], False),
 ("munic_estadic", "Que competências têm os conselhos municipais de cultura?", ["eixo1_munic_conselho_municipio", "eixo1_munic_competencia_conselho"], False),
 ("munic_estadic", "Quantos membros têm, em média, os conselhos municipais de cultura em cada região?", ["eixo1_munic_tamanho_conselho"], False),
 ("munic_estadic", "Os conselhos municipais de cultura são paritários, e como isso mudou de 2014 a 2026?", ["eixo1_munic_paridade_conselho", "eixo1_paridade_conselho_serie"], False),
 ("munic_estadic", "Os conselheiros municipais de cultura recebem capacitação?", ["eixo1_munic_capacitacao_conselho"], False),
 ("munic_estadic", "Nos municípios com plano de cultura, quantos o instituíram por lei e quantos o fizeram com participação social?", ["eixo1_munic_lei_plano", "eixo1_munic_participacao_plano"], False),
 ("munic_estadic", "Como a gestão estadual de cultura mudou em cada UF, edição a edição da ESTADIC?", ["eixo1_estadic_painel_uf"], False),
 ("munic_estadic", "Que tipo de órgão cuida da cultura nos estados, e qual a escolaridade do gestor?", ["eixo1_estadic_orgao_gestor", "eixo1_estadic_escolaridade_gestor"], False),
 ("munic_estadic", "Quantos estados têm plano, conselho e fundo de cultura?", ["eixo1_estadic_tripe"], False),
 ("munic_estadic", "Os conselhos estaduais de cultura são paritários, e que competências têm?", ["eixo1_estadic_paridade_conselho", "eixo1_estadic_competencia_conselho"], False),
 ("munic_estadic", "A cultura aparece nas políticas sociais dos estados?", ["eixo1_estadic_transversalidade"], False),
 ("munic_estadic", "Quantos estados têm legislação de patrimônio cultural?", ["eixo1_estadic_lei_patrimonio"], False),
 ("munic_estadic", "Como cada UF estava no tripé e na maturidade do SNC em 2021?", ["eixo1_estadic_mapa_uf_2021"], False),
 ("siconfi", "Quanto estados e municípios empenharam em cultura, e de que origem veio o recurso?", ["eixo1_orcamento_empenho_cultura"], False),
 ("siconfi", "Quanto os estados investem em cultura por ano e origem do recurso?", ["eixo1_orcamento_estadual_fonte", "eixo1_orcamento_estadual_uf_fonte"], False),
 ("siconfi", "Que fração da receita corrente líquida os estados destinam à cultura?", ["eixo1_orcamento_estadual_rcl"], False),
 ("siconfi", "Quanto os municípios investem em cultura por ano e origem do recurso?", ["eixo1_orcamento_municipal_fonte", "eixo1_orcamento_municipal_municipio_fonte"], False),
 ("siconfi", "Que fração da receita corrente líquida os municípios destinam à cultura, e quantos caem em cada faixa por região?", ["eixo1_orcamento_municipal_rcl", "eixo1_orcamento_municipal_faixa_rcl"], False),
 ("siop", "Quanto a União gastou diretamente em cultura por ano e origem do recurso?", ["eixo1_orcamento_federal_empenho_cultura", "eixo1_orcamento_federal_origem_direto"], False),
 ("siop", "Que fração da receita corrente líquida da União vai para a cultura?", ["eixo1_orcamento_federal_impacto_rcl", "eixo1_orcamento_federal_rcl_lpg_2023"], False),
 ("tesouro", "Qual foi a receita corrente líquida da União em cada ano?", ["eixo1_orcamento_federal_rcl_uniao"], False),
 ("cotas", "Quais pagamentos entram na base das cotas, com ou sem perfil de quem recebeu?", ["eixo2_meta3_pagamento_elegivel"], False),
 ("cotas", "Qual o perfil declarado de cada agente da LPG e da PNAB?", ["eixo2_meta3_perfil_agente"], False),
 ("cotas", "Quanto valor ficou de fora por estar acima do teto de R$ 10 milhões?", ["eixo2_meta3_diag_valores_cortados"], False),
 ("agentes", "Quando e por qual mecanismo cada agente recebeu recurso federal de fomento?", ["eixo2_meta5_evento_fomento"], False),
 ("agentes", "Por qual mecanismo cada agente entrou no fomento federal, e quando?", ["eixo2_meta5_primeiro_acesso_agente"], False),
 ("agentes", "Quantos contemplados dos editais da LPG e da PNAB eram de primeiro acesso?", ["eixo2_meta5_primeiro_acesso_contemplados"], True),
 ("salic", "Em que anos cada proponente da Rouanet teve pagamento em projeto?", ["eixo2_meta5_proponente_ano_rouanet"], True),
 ("salic", "Como terminou a prestação de contas de cada projeto da Rouanet?", ["desfecho_prestacao_contas"], True),
 ("salic", "Que histórico o proponente tinha antes da primeira aprovação do projeto?", ["historico_proponente"], True),
 ("salic", "Quanto a captação de cada projeto dependeu de poucos incentivadores?", ["concentracao_incentivadores"], True),
 ("salic", "Quanto cada projeto pagou a fornecedores, e em que situação estavam esses CNPJs?", ["fornecedores_pagamento"], True),
]
for d in dados:
    d["perguntas"] = [{"t": q, "golds": GOLD_DAS_CURADAS.get(q, []), "off": False, "camada": "gold" if q in GOLD_DAS_CURADAS else SEM_GOLD.get(d["slug"], "silver")} for q in d["perguntas"]]
por_slug = {d["slug"]: d for d in dados}
for slug, q, golds, off in PERGUNTAS_GOLD:
    por_slug[slug]["perguntas"].append({"t": q, "golds": golds, "off": off, "camada": "gold"})
ROT = {"gold": "gold", "silver": "só silver", "bronze": "só bronze"}
def selo(q):
    if q["camada"] == "gold":
        return f'<span class="camada camada-gold{" off" if q["off"] else ""}" title="{e(", ".join(q["golds"]))}">{"gold desligada" if q["off"] else "gold"}</span>'
    return f'<span class="camada camada-{q["camada"]}">{ROT[q["camada"]]}</span>'
n_perg = sum(len(d["perguntas"]) for d in dados)
n_gold = sum(1 for d in dados for q in d["perguntas"] if q["camada"] == "gold" and not q["off"])
n_off = sum(1 for d in dados for q in d["perguntas"] if q["off"])

ordem = list(NOME_EIXO)
dados.sort(key=lambda d: ordem.index(d["eixo"]))

# visão 1: fichas
chips = '<button data-e="" aria-pressed="true">Todos</button>' + "".join(
    f'<button data-e="{k}" aria-pressed="false">{v}</button>' for k, v in NOME_EIXO.items())
fichas = "".join(f'''<button class="ficha" data-e="{d["eixo"]}" data-slug="{d["slug"]}">
<span class="pill roxo">{NOME_EIXO[d["eixo"]]}</span><span class="est est-{d["estado"][0]}">{d["estado"][1]}</span>
<h3>{e(d["rotulo"])}</h3><p>{e(d["sub"])}</p>
<span class="ficha-rodape">{f'{len(d["perguntas"])} perguntas, {sum(q["camada"] == "gold" for q in d["perguntas"])} com gold' if d["perguntas"] else "perguntas a definir"} · {e(", ".join(d["sistemas"]))}</span></button>''' for d in dados)

# visão 2: da pergunta aos dados
sistemas = sorted({s for d in dados for s in d["sistemas"]})
col_s = "".join(f'<li data-s="{e(s)}">{e(s)}</li>' for s in sistemas)
col_c = "".join(f'<li data-slug="{d["slug"]}" data-ss="{e("|".join(d["sistemas"]))}">{e(d["rotulo"])}</li>' for d in dados)
col_p = "".join(f'<li data-slug="{d["slug"]}" data-ss="{e("|".join(d["sistemas"]))}" data-c="{q["camada"]}">{e(q["t"])} {selo(q)}</li>' for d in dados for q in d["perguntas"])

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
<div class="selo"><strong>Em números</strong>{len(dados)} conjuntos<br>{len(fontes)} fontes no Data Lakehouse<br>{dbt["totais"]["modelos"]} tabelas, {consumo} prontas para consumo</div>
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
<div class="diag-ctrl filtro-camada"><button data-c="" aria-pressed="true">Todas ({n_perg})</button><button data-c="gold" aria-pressed="false">Com gold ({n_gold + n_off})</button><button data-c="sem" aria-pressed="false">Sem gold ({n_perg - n_gold - n_off})</button></div>
<p class="fonte-dado">Gold é a tabela pronta para consumo. "Gold desligada" existe no código, mas não roda até a validação de segurança. Passe o mouse no selo para ver o nome da tabela.</p>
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
      const txt = (d.rotulo + ' ' + d.sub + ' ' + d.sistemas.join(' ') + ' ' + d.perguntas.map(q => q.t).join(' ')).toLowerCase();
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
      ${d.perguntas.length ? `<h4>Perguntas que responde</h4><ul>${d.perguntas.map(q => `<li>${esc(q.t)} ${q.camada === 'gold' ? `<span class="camada camada-gold${q.off ? ' off' : ''}">${q.off ? 'gold desligada' : 'gold'}</span><br><code>${q.golds.map(esc).join(', ')}</code>` : `<span class="camada camada-${q.camada}">só ${q.camada}</span>`}</li>`).join('')}</ul>` : ''}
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
  const fcs = document.querySelectorAll('.filtro-camada button');
  fcs.forEach(b => b.addEventListener('click', () => { fcs.forEach(x => x.setAttribute('aria-pressed', x === b));
    lp.forEach(l => l.hidden = b.dataset.c === 'gold' ? l.dataset.c !== 'gold' : b.dataset.c === 'sem' ? l.dataset.c === 'gold' : false); }));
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

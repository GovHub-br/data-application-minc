# docs-pages

Site de documentação dos dados do MinC, publicado no GitHub Pages, com a
identidade Lab Livre.

Existe porque o `dbt docs` não serve ao público deste projeto. Ele é um catálogo
técnico — fala de materialização, contrato e SQL compilado — e quem precisa
destes dados também é de geografia, estatística, comunicação e gestão. Este site
responde antes o que cada conjunto de dados significa e o que é preciso saber
para citá-lo sem errar.

## Como rodar

```bash
make docs-serve
```

O primeiro `make docs-*` cria um virtualenv em `docs-pages/.venv` só com
`pyyaml`. **Não é preciso ter Airflow, dbt, Poetry nem acesso ao banco.**

| Comando | O que faz | Precisa de rede |
|---|---|---|
| `make docs-collect` | Atualiza o acervo em `src/_data/` lendo o repositório | sim (git, gh) |
| `make docs-build` | Busca os PRs aceitos, regenera as páginas de dados e monta `docs-pages/site/` | só para os PRs; sem rede, usa o `prs.json` versionado |
| `make docs-serve` | Build e servidor em `localhost:8000` | idem |
| `make docs-clean` | Apaga o site e o virtualenv | não |

## Publicação e atualização automática

**O site publicado é o da branch `site`.** Para mudar o site, faça commit e push
direto nela, sem PR para a `main`:

```bash
git switch site && git pull
# edite docs-pages/web/ e rode make docs-serve para conferir
git commit -am "docs(site): ..." && git push
```

O workflow `.github/workflows/docs-pages.yaml` sempre constrói a partir da
`site` e publica `docs-pages/site/`. Ele roda a cada push na `site`, a cada push
na `main` (todo merge) e uma vez por dia, às 6h de Brasília. Por isso **"Últimas
entregas", na página Técnico, se atualiza sozinha**: o build pede ao GitHub os
20 PRs aceitos mais recentes.

O acervo (`src/_data/`) não se atualiza sozinho. Para levar ao site o estado
novo dos modelos e DAGs, traga a `main` para a `site` (`git merge origin/main`)
e rode `make docs-collect` nela.

## Estrutura

```
docs-pages/
├── tooling/
│   ├── collect.py         orquestra os coletores
│   └── collectors/        dbt, DAGs e entregas — leem o repo, nunca o banco
├── src/
│   ├── _data/             acervo coletado (JSON, versionado)
│   └── dominios.yml       curadoria dos conjuntos de dados
├── web/                   o site
│   ├── index.html         ← escritos à mão
│   ├── diagnostico.html   ←   (o topo e o rodapé de todas as páginas vêm daqui)
│   ├── documentos.html    ←
│   ├── tecnico.html       gerado por gera_tecnico.py   (acervo + prs.json)
│   ├── eixos.html         gerado por gera_eixos.py     (textos do script + mapeamentos-pnc.txt)
│   ├── conjuntos.html     gerado por gera_conjuntos.py (dominios.yml + acervo)
│   ├── site.css, tokens.css, logo/
│   ├── oficiais/          anexos dos relatórios do TED, com capa Lab Livre
│   ├── refazer/           scripts que põem a capa Lab Livre nos anexos
│   └── build.py           monta o site
└── site/                  saída do build (ignorada pelo git)
```

## O que você edita

| O que você quer | Onde |
|---|---|
| Números do site estão velhos | `make docs-collect` — não edite texto |
| Reescrever o que um conjunto significa | `src/dominios.yml` → `contexto`, `o_que_faz` |
| Perguntas ou ressalvas de um conjunto | `src/dominios.yml` → `perguntas`, `armadilhas` |
| Eixo de um conjunto novo | `web/gera_conjuntos.py` → `EIXO` |
| Storytelling e situação de cada eixo | `web/gera_eixos.py` → `EIXOS` e `HIST` |
| Metas mapeadas por eixo | reexportar o Google Doc "Mapeamentos - PNC" para `web/mapeamentos-pnc.txt` |
| Diagnóstico ("Da política ao dado") | `web/diagnostico.html` |
| Anexo novo ou data de entrega | `web/documentos.html` e o PDF em `web/oficiais/` (capa com `refazer/capas.py`) |
| Menu, topo ou rodapé | `web/diagnostico.html`, `index.html` e `documentos.html`; depois `make docs-build` |
| Aparência | `web/site.css` e `web/tokens.css` |

Se um **número** está errado no site, a correção nunca é no texto — é no
coletor ou no código que ele lê. Se uma **explicação** está errada, é no
`dominios.yml` ou no texto da página.

Ao mudar `site.css`, aumente o `?v=` do link nas páginas, senão o navegador de
quem já visitou continua com o CSS antigo.

## Regras

1. **Nunca edite à mão as páginas geradas** (`tecnico.html`, `eixos.html`,
   `conjuntos.html`). O próximo build sobrescreve.
2. **Nunca edite `src/_data/*.json` à mão.** A próxima coleta sobrescreve, e o
   número passa a mentir em silêncio.
3. **Commite o acervo junto.** Os JSONs são versionados: sem eles, o CI não
   reproduz o site.
4. **Rode `make docs-serve` antes de commitar** e abra as páginas alteradas.
5. **Toda ressalva conhecida vira `armadilhas`.** Um número sem o seu limite ao
   lado é um número que vai ser citado errado.
6. **Nada de dado pessoal nos anexos publicados.** Tudo em `web/oficiais/` é
   público.

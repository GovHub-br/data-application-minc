# Ranger

O Ranger roda no Kubernetes do MinC e aplica as políticas de acesso no Trino
([ADR 0009](../../docs/adr/0009-data-lakehouse-extracao-airflow-camadas-minio-acesso-trino.md)).
Este diretório guarda as políticas versionadas. Quem entra em cada grupo não
fica aqui: é decidido conforme a folha de papéis e acessos e feito no Ranger.

## O que existe hoje

| Grupo | Lê | Fica de fora |
|---|---|---|
| `minc_gold_leitura` | as 65 tabelas de `cultura_em_numeros` listadas em `gold-leitura.json` | as 6 golds-base com documento ou raça/PcD por linha e os 2 painéis do Eixo 1 com a cor ou raça do gestor de cultura (lista em `gold-leitura.json`). `analise_rouanet` e qualquer outro schema |

São quatro políticas. Três porque o Trino confere o acesso em degraus: `use`/`show` no catálogo, `use`/`show` no schema e `select` nas tabelas. A quarta é a de execução de consulta (`execute` em `queryid`): sem ela o Trino recusa qualquer consulta, mesmo com as outras três. Só leitura, sem máscara, porque as tabelas
liberadas não têm dado pessoal. Os outros perfis da folha (analista, engenharia,
dado pessoal, admin) entram quando o MinC validar a folha.

## Antes de aplicar

O Trino em que isto se aplica é o de **homologação** (catálogo `hml_analytics`), embora a interface dele se identifique como *production*. O login de cada pessoa é criado pela equipe de virtualização do MinC, num arquivo do Trino no Kubernetes; o usuário criado no Ranger precisa ter o mesmo nome desse login, e a senha que o Ranger pede ao cadastrar não é usada pelo Trino.


Confira no admin do Ranger e ajuste em `gold-leitura.json`:

| Campo | Valor no arquivo | Situação |
|---|---|---|
| `service` | `trino_minc` | conferido em 14/12/2026 (exibido como "Trino MINC") |
| `catalog` | `hml_analytics` | conferido em 14/12/2026 na política `full_access_hml_analytics` |
| grupo | `minc_gold_leitura` | o nome tem de ser exatamente esse, igual ao grupo criado no Ranger |
| execução de consulta | recurso `queryid` = `*`, acesso `execute` | é o recurso da política 9 do serviço; conferir o nome do recurso nela |

## Aplicar

**Pela interface.** Settings › Users/Groups › Groups › Add New Group, nome
`minc_gold_leitura`, e incluir os usuários. Depois, no serviço Trino MINC, Add
New Policy para as três primeiras políticas de `gold-leitura.json`. Em *table*, deixe **include**
e cole as 65 tabelas da lista. A de execução não é política nova: abra a política 9
(execução de consulta) e acrescente o grupo `minc_gold_leitura` com a permissão
`execute`. O Ranger não aceita duas políticas com o mesmo recurso.

**Pela API**, com um usuário admin do Ranger em variável de ambiente (nunca no
arquivo):

```bash
curl -u "$RANGER_USER:$RANGER_PASSWORD" -H 'Content-Type: application/json' \
  -X POST "$RANGER_URL/service/xusers/secure/groups" \
  -d '{"name": "minc_gold_leitura", "description": "Leitura das golds de cultura_em_numeros"}'

jq -c '.[]' infra/ranger/gold-leitura.json | while read -r p; do
  curl -u "$RANGER_USER:$RANGER_PASSWORD" -H 'Content-Type: application/json' \
    -X POST "$RANGER_URL/service/public/v2/api/policy/apply" -d "$p"
done
```

O endpoint `policy/apply` não existe em versões antigas do Ranger (o rodapé mostra 2.0): confira antes. Sem ele, crie as três primeiras com `POST $RANGER_URL/service/public/v2/api/policy` e acrescente o grupo à política 9 pela interface. `policy/apply` procura a política pelo recurso: se já existe uma (caso da política 9, em `queryid`), junta o grupo a ela; se não, cria. Rodar de novo é seguro.

## Conferir

Com um usuário do grupo, no Trino:

```sql
SELECT count(*) FROM hml_analytics.cultura_em_numeros.eixo1_munic_tripe;          -- responde
SELECT count(*) FROM hml_analytics.cultura_em_numeros.eixo2_meta3_perfil_agente;   -- Access Denied
SELECT count(*) FROM hml_analytics.salic.silver_sac_projeto_rouanet;               -- Access Denied
```

## O que o grupo nunca recebe

- A política 1 (`all - trinouser`), que dá *impersonate*: com ela dá para consultar em nome de outro usuário e a auditoria registra a pessoa errada.
- *Delegate Admin* em qualquer política: deixaria o grupo dar acesso a outros.

## Se o teste falhar

Se alguma ferramenta (DBeaver, Superset) definir propriedade de sessão do catálogo, o Ranger nega com `SetCatalogSessionProperty`. Aí o grupo entra também na política 4 (`all - catalog, sessionproperty`) e esta lista ganha uma quinta entrada.

## Gold nova

Gold nova em `cultura_em_numeros` **não** entra sozinha: a política lista as
tabelas liberadas. Para liberar, acrescente o nome em `gold-leitura.json` num PR
e aplique de novo. Gold com documento, nome, raça ou PcD por linha, inclusive de
agente público, não entra na lista sem decisão do MinC.

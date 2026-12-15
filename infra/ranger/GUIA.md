# Ranger

O Ranger roda no Kubernetes do MinC e aplica as políticas de acesso no Trino
([ADR 0009](../../docs/adr/0009-data-lakehouse-extracao-airflow-camadas-minio-acesso-trino.md)).
Este diretório guarda as políticas versionadas. Quem entra em cada grupo não
fica aqui: é decidido conforme a folha de papéis e acessos e feito no Ranger.

## O que existe hoje

| Grupo | Lê | Fica de fora |
|---|---|---|
| `minc_gold_leitura` | todas as tabelas de `cultura_em_numeros` | as 6 golds-base com documento ou raça/PcD por linha e os 2 painéis do Eixo 1 com a cor ou raça do gestor de cultura (lista em `gold-leitura.json`). `analise_rouanet` e qualquer outro schema |

São três políticas, porque o Trino confere o acesso em degraus: `use`/`show` no catálogo, `use`/`show` no schema e `select` nas tabelas. Só leitura, sem máscara, porque as tabelas
liberadas não têm dado pessoal. Os outros perfis da folha (analista, engenharia,
dado pessoal, admin) entram quando o MinC validar a folha.

## Antes de aplicar

Confira no admin do Ranger e ajuste em `gold-leitura.json`:

| Campo | Valor no arquivo | LACUNA |
|---|---|---|
| `service` | `trino_minc` | conferido em 14/12/2026 (exibido como "Trino MINC") |
| `catalog` | `hml_analytics` | conferido em 14/12/2026 na política `full_access_hml_analytics` |

## Aplicar

**Pela interface.** Settings › Users/Groups › Groups › Add New Group, nome
`minc_gold_leitura`, e incluir os usuários. Depois, no serviço Trino MINC, Add
New Policy para cada uma das três políticas de `gold-leitura.json`. Em *table*, marque **exclude**
e cole as 8 tabelas.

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

`policy/apply` cria ou atualiza pelo nome, então rodar de novo é seguro.

## Conferir

Com um usuário do grupo, no Trino:

```sql
SELECT count(*) FROM hml_analytics.cultura_em_numeros.eixo1_munic_tripe;          -- responde
SELECT count(*) FROM hml_analytics.cultura_em_numeros.eixo2_meta3_perfil_agente;   -- Access Denied
SELECT count(*) FROM hml_analytics.salic.silver_sac_projeto_rouanet;               -- Access Denied
```

## Gold nova

Gold nova em `cultura_em_numeros` entra sozinha (a política é `*` menos a
lista). Se ela tiver documento, nome, raça ou PcD por linha, inclusive de agente público, inclua o nome na
lista de exclusão no mesmo PR.

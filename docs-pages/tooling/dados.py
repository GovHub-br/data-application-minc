"""
dados.py: junta o acervo coletado com a curadoria escrita à mão.

O acervo (`src/_data/*.json`) diz o que existe. A curadoria (`src/dominios.yml`)
diz o que aquilo significa. Este módulo cruza os dois e entrega ao template um
contexto pronto — para que nenhum template precise calcular nada.

Regra que sustenta o site inteiro: **nenhum número é digitado num template**.
Se o número que você quer não existe aqui, ele se calcula aqui, e o template
consome. Número escrito à mão mente na primeira mudança do repositório.
"""

from __future__ import annotations

import re
from typing import Any

import yaml

from tooling.common import CURADORIA, log, read_json


# Tags que marcam camada, eixo ou meta, não domínio: cada uma cobre dezenas ou
# centenas de modelos de pastas diferentes, e declarar uma delas num domínio
# despejaria tudo isso no card sem nenhum aviso.
_TAG_GENERICA = re.compile(r"(bronze|silver|gold|intermediate|eixo\d+|meta\d+)")


def _tags_declaradas(item: dict[str, Any]) -> list[str]:
    """As `tags:` de um domínio do dominios.yml, como lista.

    Aceita texto solto, como o dbt aceita no schema*.yml: sem isso,
    `tags: ibge_territorial` seria percorrido letra por letra.
    """
    slug = item["slug"]
    tags = item.get("tags") or []
    if isinstance(tags, str):
        tags = [tags]
    if not isinstance(tags, list) or not all(isinstance(t, str) for t in tags):
        raise SystemExit(f"domínio '{slug}': `tags:` tem de ser texto ou lista de textos")
    for tag in tags:
        if _TAG_GENERICA.fullmatch(tag):
            raise SystemExit(
                f"domínio '{slug}' declara a tag '{tag}', que marca camada, eixo "
                f"ou meta, não domínio. Use uma tag específica dos modelos dele."
            )
    return tags


def _curadoria() -> dict[str, Any]:
    if not CURADORIA.exists():
        raise SystemExit(f"falta a curadoria: {CURADORIA}")
    dados = yaml.safe_load(CURADORIA.read_text(encoding="utf-8")) or {}
    if not dados.get("dominios"):
        raise SystemExit("dominios.yml não declara nenhum domínio")
    return dados


def _modelos_por_meta(modelos: list[dict[str, Any]]) -> dict[int, list[dict[str, Any]]]:
    """Os modelos de cada meta: as golds dela e tudo que elas consomem.

    Gold de produto (ADR 0010) entra no domínio pela meta do nome
    (`eixo2_meta5_*` -> domínio com `meta: 5`), não pela pasta: a pasta do
    produto reúne metas de domínios diferentes. As silvers e intermediates do
    produto moram na pasta da fonte (`bbagil/`, `ancine/`, `intermediate/`...),
    que não é domínio curado, e entram pela linhagem das golds.
    """
    por_nome = {m["nome"]: m for m in modelos}
    por_meta: dict[int, list[dict[str, Any]]] = {}
    for m in modelos:
        if m.get("meta") is not None:
            por_meta.setdefault(m["meta"], []).append(m)

    for modelos_da_meta in por_meta.values():
        vistos = {g["nome"] for g in modelos_da_meta}
        fila = [d for g in modelos_da_meta for d in g.get("depende_de", [])]
        while fila:
            nome = fila.pop()
            if nome in vistos or nome not in por_nome:
                continue
            vistos.add(nome)
            modelos_da_meta.append(por_nome[nome])
            fila.extend(por_nome[nome].get("depende_de", []))
    return por_meta


def montar() -> dict[str, Any]:
    dbt = read_json("dbt")
    airflow = read_json("airflow")
    entregas = read_json("entregas")
    curada = _curadoria()

    if not dbt:
        raise SystemExit(
            "acervo vazio — rode `make docs-collect` antes de `make docs-build`"
        )

    modelos = dbt.get("modelos", [])
    por_dominio: dict[str, list[dict[str, Any]]] = {}
    por_tag: dict[str, list[dict[str, Any]]] = {}
    for m in modelos:
        por_dominio.setdefault(m["dominio"], []).append(m)
        for tag in m.get("tags", []):
            por_tag.setdefault(tag, []).append(m)

    dominios: list[dict[str, Any]] = []
    por_meta = _modelos_por_meta(modelos)
    no_site = {m["nome"] for ms in por_meta.values() for m in ms}

    for item in curada["dominios"]:
        slug = item["slug"]
        # Um domínio casa modelos de três jeitos: pela pasta com o nome dele,
        # pela `meta:` (as golds eixo<N>_meta<M>_* e o que elas consomem) e
        # pelas `tags:` que declara. A tag serve ao domínio que divide a pasta
        # com outros, como o ibge_territorial dentro de models/ibge/. Ela é
        # declarada e nunca inferida do slug: a mesma palavra marca coisas
        # diferentes (`agentes` é o domínio da Meta 5 e também um banco do
        # SALIC), e casar por coincidência moveria tabela de card sem aviso.
        seus = por_dominio.get(slug, []) + por_meta.get(item.get("meta"), [])
        for tag in _tags_declaradas(item):
            if tag not in por_tag:
                raise SystemExit(
                    f"domínio '{slug}' declara a tag '{tag}', que nenhum modelo "
                    f"tem. Confira a grafia no schema*.yml dos modelos."
                )
            seus += por_tag[tag]
        seus = list({m["nome"]: m for m in seus}.values())
        no_site |= {m["nome"] for m in seus}
        if not seus and not item.get("sem_modelos"):
            # Falhar aqui é de propósito: slug que não casa é quase sempre erro
            # de digitação, e um domínio vazio passaria despercebido no site.
            raise SystemExit(
                f"domínio '{slug}' não casou nenhum modelo. Confira se a pasta "
                f"dbt/minc/models/{slug}_dbt/ existe, se há gold eixo<N>_meta<M>_* "
                f"para a `meta:` dele, declare as `tags:` que marcam os modelos "
                f"dele, ou declare `sem_modelos: true`."
            )

        camadas: dict[str, list[dict[str, Any]]] = {}
        for m in seus:
            camadas.setdefault(m["camada"], []).append(m)

        golds = sorted(camadas.get("gold", []), key=lambda m: m["nome"])
        dominios.append(
            {
                **item,
                "modelos": sorted(seus, key=lambda m: (m["camada"], m["nome"])),
                "camadas": camadas,
                "golds": golds,
                "metricas": {
                    "modelos": len(seus),
                    "testes": sum(m["testes"] for m in seus),
                    "com_descricao": sum(1 for m in seus if m["descricao"]),
                    "gold": len(golds),
                },
            }
        )

    # A pasta do produto não é domínio: suas golds já entraram pela meta. Só
    # sobra aviso para gold de produto cuja meta nenhum domínio declara.
    metas_curadas = {d.get("meta") for d in curada["dominios"]}
    sem_dominio = {
        m["dominio"]
        for m in modelos
        if m.get("meta") is not None and m["meta"] not in metas_curadas
    }
    produtos = {m["dominio"] for m in modelos if m.get("meta") is not None}
    fora = set(por_dominio) - {d["slug"] for d in curada["dominios"]}
    fora -= produtos - sem_dominio
    # pasta de fonte cujos modelos já entraram todos por meta ou por tag
    fora = {d for d in fora if any(m["nome"] not in no_site for m in por_dominio[d])}
    if fora:
        log.warning(
            "domínios sem curadoria, fora do site: %s — acrescente em dominios.yml",
            ", ".join(sorted(fora)),
        )

    dags = airflow.get("dags", [])
    descritos = sum(1 for m in modelos if m["descricao"])

    metricas = {
        "modelos": len(modelos),
        "dominios": len(dominios),
        "dags": len(dags),
        "fontes": airflow.get("totais", {}).get("fontes", 0),
        "clientes": airflow.get("totais", {}).get("clientes", 0),
        "testes": sum(m["testes"] for m in modelos),
        "tabelas_origem": dbt.get("totais", {}).get("sources", 0),
        "com_descricao": descritos,
        "cobertura_descricao": round(100 * descritos / len(modelos)) if modelos else 0,
        "entregas": entregas.get("totais", {}).get("entregas", 0),
        "prs": entregas.get("totais", {}).get("pull_requests", 0),
        "desde": entregas.get("totais", {}).get("primeiro_commit", ""),
        "ate": entregas.get("totais", {}).get("ultimo_commit", ""),
    }

    return {
        "programa": curada.get("programa", {}),
        "metas": curada.get("metas", []),
        "dominios": dominios,
        "metricas": metricas,
        "dags": dags,
        "por_fonte": airflow.get("por_fonte", {}),
        "clientes": airflow.get("clientes", []),
        "sources": dbt.get("sources", []),
        "entregas": entregas.get("entregas", []),
        "pull_requests": entregas.get("pull_requests", []),
        "por_mes": entregas.get("por_mes", {}),
        "modelos": modelos,
    }

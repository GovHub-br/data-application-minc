"""Normas estaduais dos 14 estados com API pública (Eixo 3, issue #299).

A fonte, os campos, a conferência e o que fica de fora estão em
``cliente_legislacao_estadual``. Segue o caminho de seeds do ADR 0012, com um
estado e um ano por período::

    API do estado
      ─▶ raw/legislacao_estadual/<sistema>/uf=UF/ano=AAAA/<run>_pagina_NNNN.json
         raw/legislacao_estadual/<sistema>/uf=UF/ano=AAAA/<run>_coleta.json
      ─▶ staging/legislacao_estadual/<sistema>/uf=UF/ano=AAAA/<run>.parquet
      ─▶ Postgres seeds.legislacao_estadual_<sistema>

Uma tabela por sistema de origem: os sete estados do SAPL dividem uma, e cada
um dos outros sete tem a sua. O ``coleta.json`` é gravado por último, depois da
conferência: um run sem ele é de uma tentativa que não fechou.

**Carga.** Cada run relê de 2022 ao ano corrente, porque as assembleias
cadastram e corrigem norma de ano passado, e substitui o período inteiro
(``DELETE`` + ``COPY`` na mesma transação). Reexecutar não duplica, e norma que
saiu da origem sai da tabela. A conferência vai para
``seeds.legislacao_estadual_controle_carga``.

**Um estado não derruba o outro.** Cada estado é um grupo de tasks próprio. Se a
API de um falhar, os outros carregam, o que falhou fica com a carga anterior, e
o run termina em falha, para alguém ver. Para repetir só ele, dispare com
``ufs``.

**Tabelas criadas no começo.** Antes de ler qualquer API, o run cria as oito
tabelas vazias, se ainda não existem. A ``silver_normas`` junta as oito bronzes,
e a falta de uma tabela derrubaria a silver inteira. Assim, o estado que nunca
carregou só aparece sem norma na ``silver_cobertura``.

**Ano corrente sem norma.** Em janeiro um estado pode ainda não ter publicado
nada: o período não é carregado, com aviso no log. Em ano encerrado, zero norma
é falha.

Mensal por padrão (Variable ``dynamic_schedules``). Conexões
``minio_datalakehouse`` e a do Postgres de ``get_postgres_conn``.
"""

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow.exceptions import AirflowFailException
from airflow.sdk import Param, TriggerRule, dag, get_current_context, task, task_group

import cliente_legislacao_estadual as legislacao
import datalakehouse
import schemas_minc as schemas
import seeds_carga
from openmetadata.lineage import publicar_linhagem, tabela
from postgres_helpers import get_postgres_conn
from schedule_loader import get_dynamic_schedule

_LOG = "[legislacao_estadual_dag.py]"
_FONTE = schemas.FONTE_LEGISLACAO_ESTADUAL
_ASSET_STAGING = datalakehouse.asset(f"{datalakehouse.CAMADA_STAGING}/{_FONTE}/")

default_args = {
    "owner": "MinC",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}


def _extrair_ano(
    http: legislacao.ClienteHttp, uf: str, ano: int, run_id: str, ano_corrente: int
) -> dict[str, Any] | None:
    """Lê um ano de um estado; devolve a carga, ou ``None`` se não há norma ainda."""
    sistema = legislacao.ESTADOS[uf].sistema

    def key(camada: str, nome: str, extensao: str) -> str:
        return str(
            datalakehouse.caminho_particionado(
                camada, _FONTE, sistema, {"uf": uf, "ano": ano}, nome, extensao
            )
        )

    def gravar(numero: int, corpo: bytes) -> str:
        destino = key(datalakehouse.CAMADA_RAW, f"{run_id}_pagina_{numero:04d}", "json")
        datalakehouse.gravar_bytes_em_partes(corpo, destino)
        return destino

    coleta = legislacao.coletar(http, uf, ano, gravar, ano_corrente)
    key_coleta = key(datalakehouse.CAMADA_RAW, f"{run_id}_coleta", "json")
    resumo = json.dumps(coleta.resumo(), ensure_ascii=False, indent=1)
    datalakehouse.gravar_bytes_em_partes(resumo.encode(), key_coleta)
    linhas = coleta.linhas()
    if not linhas:
        logging.warning("%s %s: nenhuma norma ainda", _LOG, coleta.periodo)
        return None
    dt_ingest = datetime.now(timezone.utc)
    key_staging = key(datalakehouse.CAMADA_STAGING, run_id, "parquet")
    datalakehouse.gravar_parquet(linhas, key_staging, dt_ingest=dt_ingest)
    return {
        "fonte": _FONTE,
        "entidade": sistema,
        "periodo": coleta.periodo,
        "tabela": coleta.sistema.tabela,
        "arquivo": coleta.estado.url,
        "linhas_origem": coleta.total,
        "key_raw": key_coleta,
        "key_staging": key_staging,
        "dt_ingest": dt_ingest.isoformat(),
    }


def _extrair(uf: str, anos: list[int]) -> list[dict[str, Any]]:
    """Lê os anos de um estado, um depois do outro, e devolve uma carga por ano."""
    run_id, data = datalakehouse.run_atual()
    with legislacao.ClienteHttp() as http:
        cargas = [
            _extrair_ano(http, uf, ano, run_id, data.year)
            for ano in anos or legislacao.anos_padrao(data.date())
        ]
    return [c for c in cargas if c is not None]


@task(trigger_rule=TriggerRule.ONE_FAILED)
def falhar_se_algo_falhou() -> None:
    """Deixa o run vermelho: a ``publicar_linhagem`` roda mesmo depois de uma
    falha, e como última task esconderia o erro."""
    raise AirflowFailException("um ou mais estados não carregaram")


@dag(
    dag_id="legislacao_estadual_dag",
    schedule=get_dynamic_schedule("legislacao_estadual_dag", default="@monthly"),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    params={
        "ufs": Param(
            [],
            type="array",
            items={"type": "string", "enum": sorted(legislacao.ESTADOS)},
            description="Estados a carregar. Vazio é todos os que têm API.",
        ),
        "anos": Param(
            [],
            type="array",
            items={"type": "integer", "minimum": 1900},
            description=(
                "Anos a carregar. Vazio é de 2022 ao ano corrente. Se uma norma "
                "mudou de ano na origem, recarregue os dois anos: só com o novo, "
                "ela fica repetida até a próxima carga completa."
            ),
        ),
    },
    tags=["minc", "legislacao_estadual", "eixo3", "datalakehouse", "seeds"],
)
def legislacao_estadual_dag() -> None:
    """Carrega as normas dos 14 estados com API de legislação no schema seeds."""

    @task
    def criar_tabelas() -> None:
        """Cria as oito tabelas de ``seeds`` que ainda não existem, vazias."""
        for sistema in legislacao.SISTEMAS.values():
            seeds_carga.garantir_tabela(
                get_postgres_conn(),
                schemas.SCHEMA_SEEDS,
                sistema.tabela,
                [*sistema.colunas, "dt_ingest"],
            )

    @task
    def listar_estados() -> list[str]:
        """Os estados pedidos em ``ufs``, ou todos os do catálogo."""
        return get_current_context()["params"]["ufs"] or sorted(legislacao.ESTADOS)

    # Em 14/12/2026, os cinco anos do Pará levaram 20 minutos, e os dos outros
    # estados, menos de 10.
    @task(execution_timeout=timedelta(hours=3))
    def extrair(uf: str) -> list[dict[str, Any]]:
        """Lê as normas do estado e grava o raw e o Parquet de cada ano."""
        return _extrair(uf, get_current_context()["params"]["anos"])

    # Um estado por vez: sete deles gravam na mesma tabela, e a criação dela e
    # a do controle não podem correr em paralelo.
    @task(
        max_active_tis_per_dag=1,
        outlets=[
            _ASSET_STAGING,
            *(
                tabela(schemas.SCHEMA_SEEDS, s.tabela)
                for s in legislacao.SISTEMAS.values()
            ),
        ],
    )
    def carregar_seeds(cargas: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Substitui cada ano do estado em ``seeds`` pelo Parquet do run.

        Com ``linhas_esperadas``, a contagem é conferida antes do commit: se não
        bater com a origem, a transação é desfeita e a carga anterior fica.
        """
        feitas = []
        for carga in cargas:
            df = datalakehouse.ler_parquet(carga["key_staging"])
            carregadas = seeds_carga.substituir_periodo(
                get_postgres_conn(),
                df,
                schemas.SCHEMA_SEEDS,
                carga["tabela"],
                legislacao.COLUNA_PERIODO,
                carga["periodo"],
                linhas_esperadas=carga["linhas_origem"],
            )
            feitas.append(
                {**carga, "linhas_parquet": len(df), "linhas_carregadas": carregadas}
            )
        return feitas

    @task(
        max_active_tis_per_dag=1,
        outlets=[tabela(schemas.SCHEMA_SEEDS, seeds_carga.tabela_controle(_FONTE))],
    )
    def registrar_conferencia(cargas: list[dict[str, Any]]) -> None:
        """Grava a conferência e falha se origem, Parquet e banco divergem."""
        if not cargas:
            return
        seeds_carga.registrar_carga(
            get_postgres_conn(), schemas.SCHEMA_SEEDS, _FONTE, cargas
        )
        seeds_carga.conferir_contagens(cargas)

    # Grupo mapeado, e não três .expand() em sequência: no .expand() a falha de
    # um estado pararia a carga de todos.
    @task_group
    def por_estado(uf: str) -> None:
        registrar_conferencia(carregar_seeds(extrair(uf)))

    estados = listar_estados()
    criar_tabelas() >> estados
    cargas = por_estado.expand(uf=estados)
    cargas >> [publicar_linhagem(), falhar_se_algo_falhou()]


legislacao_estadual_dag()

"""Pontos de Cultura da Rede Cultura Viva, pela API do Mapa da Cultura (Eixo 5).

Os Pontos de Cultura são os agentes do Mapa da Cultura com o selo 6, "Ponto de
Cultura" (ver ``cliente_cultura_viva``, onde estão a fonte, os campos pedidos e
as limitações). Segue o caminho de seeds do ADR 0012::

    /api/agent/find?@seals=IN(6)
          ─▶ raw/cultura_viva/pontos_de_cultura/<dia>/<run>/pagina_NNNN.json
             raw/cultura_viva/pontos_de_cultura/<dia>/<run>/coleta.json
          ─▶ staging/cultura_viva/pontos_de_cultura/<dia>/<run>.parquet
          ─▶ Postgres seeds.cultura_viva_pontos_de_cultura

``<dia>`` é ``ano=AAAA/mes=MM/dia=DD``. O raw de cada página é o corpo da
resposta como veio. O ``coleta.json`` é gravado por último, depois da
conferência, com o total antes e depois da paginação e a key de cada página: a
pasta de um run vale pelo ``coleta.json`` dela, e uma pasta sem ele é de uma
tentativa que não fechou. O retry de uma task regrava na mesma pasta; se a nova
tentativa tiver menos páginas, os ``pagina_NNNN.json`` que sobraram da anterior
ficam lá, fora do ``coleta.json``, e não valem.

**Carga.** Completa: cada run substitui todos os pontos do selo em ``seeds``
(``DELETE`` + ``COPY`` na mesma transação, com ``_selo`` como período), então
reexecutar não duplica, e o ponto que perdeu o selo sai da tabela. O histórico
fica no raw. A conferência (total da API, linhas do Parquet e do banco) vai
para ``seeds.cultura_viva_controle_carga``, e a task falha se as três não
baterem.

**Limitação que pesa na contagem por município.** Cerca de um quarto dos
pontos, quase todos certificados em 2025 e 2026, vem sem código IBGE do
município, e a maioria desses sem endereço público: o endereço está marcado
como privado no cadastro. A carga não tenta completar; o município sai do
banco do Mapas, num cruzamento na Intermediate. Ver a docstring do cliente.

Mensal por padrão (Variable ``dynamic_schedules``). Conexões
``minio_datalakehouse`` e a do Postgres de ``get_postgres_conn``.
"""

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow.sdk import dag, task

import cliente_cultura_viva as cultura_viva
import datalakehouse
import schemas_minc as schemas
import seeds_carga
from openmetadata.lineage import publicar_linhagem, tabela
from postgres_helpers import get_postgres_conn
from schedule_loader import get_dynamic_schedule

_LOG = "[cultura_viva_dag.py]"
_FONTE = schemas.FONTE_CULTURA_VIVA
_ENTIDADE = cultura_viva.ENTIDADE
_ASSET_STAGING = datalakehouse.asset(f"{datalakehouse.CAMADA_STAGING}/{_FONTE}/")

default_args = {
    "owner": "MinC",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}


def _extrair() -> dict[str, Any]:
    """Pagina a API, grava as páginas e a coleta no raw e o Parquet no staging.

    ``coletar`` valida cada página antes de chamar ``gravar_pagina`` e confere
    a coleta no fim: se a conferência falha, a exceção sobe daqui antes do
    ``coleta.json`` e do Parquet, e a pasta do run fica sem ``coleta.json``.
    """
    run_id, data = datalakehouse.run_atual()

    def gravar_pagina(pagina: cultura_viva.Pagina) -> str:
        key = datalakehouse.caminho_no_run(
            datalakehouse.CAMADA_RAW,
            _FONTE,
            _ENTIDADE,
            run_id,
            data,
            f"pagina_{pagina.numero:04d}",
        )
        datalakehouse.gravar_bytes_em_partes(pagina.corpo, key)
        return str(key)

    with cultura_viva.ClienteCulturaViva() as cliente:
        coleta = cultura_viva.coletar(cliente, gravar_pagina)
    linhas = coleta.linhas()
    key_coleta = datalakehouse.caminho_no_run(
        datalakehouse.CAMADA_RAW, _FONTE, _ENTIDADE, run_id, data, "coleta"
    )
    resumo = json.dumps(coleta.resumo(), ensure_ascii=False, indent=1)
    datalakehouse.gravar_bytes_em_partes(resumo.encode(), key_coleta)
    dt_ingest = datetime.now(timezone.utc)
    key_staging = datalakehouse.caminho(
        datalakehouse.CAMADA_STAGING, _FONTE, _ENTIDADE, run_id, data
    )
    datalakehouse.gravar_parquet(linhas, key_staging, dt_ingest=dt_ingest)
    logging.info(
        "%s %s: %d pontos em %d páginas",
        _LOG,
        _ENTIDADE,
        len(linhas),
        len(coleta.paginas),
    )
    return {
        "fonte": _FONTE,
        "entidade": _ENTIDADE,
        "periodo": str(cultura_viva.SELO_PONTO_DE_CULTURA),
        "tabela": cultura_viva.tabela_seeds(),
        "arquivo": f"{cultura_viva.URL_API}/agent/find",
        "linhas_origem": coleta.total_antes,
        "key_raw": key_coleta,
        "key_staging": key_staging,
        "dt_ingest": dt_ingest.isoformat(),
    }


@dag(
    dag_id="cultura_viva_dag",
    schedule=get_dynamic_schedule("cultura_viva_dag", default="@monthly"),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["minc", "cultura_viva", "mapa_da_cultura", "datalakehouse", "seeds"],
)
def cultura_viva_dag() -> None:
    """Carrega os Pontos de Cultura (selo 6 do Mapa da Cultura) no schema seeds."""

    @task(execution_timeout=timedelta(minutes=30))
    def extrair() -> dict[str, Any]:
        """Pagina a API, grava cada página no raw como veio e o Parquet no staging."""
        return _extrair()

    @task(
        outlets=[
            _ASSET_STAGING,
            tabela(schemas.SCHEMA_SEEDS, cultura_viva.tabela_seeds()),
        ]
    )
    def carregar_seeds(carga: dict[str, Any]) -> dict[str, Any]:
        """Substitui todos os pontos do selo em ``seeds`` pelo Parquet do run.

        Com ``linhas_esperadas``, a contagem no banco é conferida antes do
        commit: se não bater com a API, a transação é desfeita e a tabela fica
        com a carga anterior, em vez de ficar errada até alguém notar.
        """
        df = datalakehouse.ler_parquet(carga["key_staging"])
        carregadas = seeds_carga.substituir_periodo(
            get_postgres_conn(),
            df,
            schemas.SCHEMA_SEEDS,
            carga["tabela"],
            cultura_viva.COLUNA_SELO,
            carga["periodo"],
            linhas_esperadas=carga["linhas_origem"],
        )
        return {**carga, "linhas_parquet": len(df), "linhas_carregadas": carregadas}

    @task(outlets=[tabela(schemas.SCHEMA_SEEDS, seeds_carga.tabela_controle(_FONTE))])
    def registrar_conferencia(carga: dict[str, Any]) -> None:
        """Grava a conferência e falha se origem, Parquet e banco divergem."""
        seeds_carga.registrar_carga(
            get_postgres_conn(), schemas.SCHEMA_SEEDS, _FONTE, [carga]
        )
        seeds_carga.conferir_contagens([carga])

    registrar_conferencia(carregar_seeds(extrair())) >> publicar_linhagem()


cultura_viva_dag()

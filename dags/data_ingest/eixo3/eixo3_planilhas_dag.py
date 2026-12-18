"""Planilhas da equipe do Eixo 3 do Cultura em Números para ``seeds``.

As premiações são da issue #304; a legislação, da #313.

Legislação sobre patrimônio e memória e valor dos prêmios de culturas populares. O
que cada planilha tem, e por que não há de onde baixá-las, está em
``cliente_eixo3_planilhas``. Segue o caminho de seeds do ADR 0012, com a versão da
planilha como período, e parte de um arquivo que uma pessoa coloca no MinIO::

    entrada/eixo3/<entidade>/versao=AAAA-MM-DD/<nome>.xlsx
      ─▶ raw/eixo3/<entidade>/versao=AAAA-MM-DD/<run>.xlsx
      ─▶ staging/eixo3/<entidade>/versao=AAAA-MM-DD/<run>.parquet
      ─▶ Postgres seeds.eixo3_<entidade>

A planilha é conferida antes de ir para o raw: arquivo errado não deixa nada
gravado. O raw guarda a cópia de cada run, e trocar o arquivo da entrada não muda o
que já foi carregado. Cada versão fica ao lado das anteriores, e recarregar a mesma
a substitui (``DELETE`` + ``COPY`` na mesma transação), então reexecutar não
duplica. A conferência vai para ``seeds.eixo3_controle_carga``.

**Como disparar.** Manual, quando há arquivo novo. Vazio, carrega a versão mais
recente de cada planilha que está na entrada, e falha se não há nenhuma. Com
``entidades``, falha se faltar uma das pedidas. Uma planilha com erro não impede a
outra de carregar, e o run termina em falha, para alguém ver.
"""

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow.exceptions import AirflowFailException
from airflow.sdk import Param, TriggerRule, dag, get_current_context, task, task_group

import cliente_eixo3_planilhas as eixo3
import datalakehouse
import schemas_minc as schemas
import seeds_carga
from openmetadata.lineage import publicar_linhagem, tabela
from postgres_helpers import get_postgres_conn

_LOG = "[eixo3_planilhas_dag.py]"
_FONTE = schemas.FONTE_EIXO3
_ASSET_STAGING = datalakehouse.asset(f"{datalakehouse.CAMADA_STAGING}/{_FONTE}/")

# Arquivo errado não se conserta sozinho: a nova tentativa é só para o MinIO e o banco.
default_args = {
    "owner": "MinC",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _run_id() -> str:
    return str(get_current_context()["dag_run"].run_id)


def _key(camada: str, entidade: str, versao: str, extensao: str) -> str:
    return datalakehouse.caminho_particionado(
        camada, _FONTE, entidade, {eixo3.COLUNA_VERSAO: versao}, _run_id(), extensao
    )


def _keys_na_entrada(entidade: str) -> list[str]:
    objetos = datalakehouse.listar_objetos(eixo3.prefixo_entrada(entidade))
    return [str(objeto["Key"]) for objeto in objetos]


@task(trigger_rule=TriggerRule.ONE_FAILED)
def falhar_se_algo_falhou() -> None:
    """Deixa o run vermelho: a ``publicar_linhagem`` roda mesmo depois de uma
    falha, e como última task esconderia o erro."""
    raise AirflowFailException("uma ou mais planilhas do Eixo 3 não carregaram")


@dag(
    dag_id="eixo3_planilhas_dag",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    params={
        "entidades": Param(
            [],
            type="array",
            items={"type": "string", "enum": list(eixo3.PLANILHAS)},
            description="Planilhas a carregar. Vazio é as que estão na entrada.",
        ),
        "versao": Param(
            "",
            type="string",
            pattern=r"^(\d{4}-\d{2}-\d{2})?$",
            description=(
                "Versão a carregar (AAAA-MM-DD). Vazio é a mais recente. Use junto "
                "com entidades: vale para todas as planilhas do run."
            ),
        ),
    },
    tags=["minc", "eixo3", "datalakehouse", "seeds"],
)
def eixo3_planilhas_dag() -> None:
    """Carrega no schema seeds as planilhas que a equipe do Eixo 3 monta."""

    @task
    def listar_planilhas() -> list[str]:
        """As planilhas pedidas, ou as que têm arquivo na pasta de entrada."""
        params = get_current_context()["params"]
        if params["entidades"]:
            return list(params["entidades"])
        achadas = [
            entidade
            for entidade in eixo3.PLANILHAS
            if any(not key.endswith("/") for key in _keys_na_entrada(entidade))
        ]
        if not achadas:
            raise FileNotFoundError(
                f"nenhuma planilha em s3://{datalakehouse.BUCKET}/"
                f"{eixo3.PREFIXO_ENTRADA}<entidade>/versao=AAAA-MM-DD/"
            )
        logging.info("%s na entrada: %s", _LOG, achadas)
        return achadas

    @task
    def entrada_para_raw(entidade: str) -> dict[str, Any]:
        """Confere a planilha da entrada e guarda a cópia do run no raw."""
        versao = get_current_context()["params"]["versao"] or None
        arquivo = eixo3.arquivo_da_entrada(_keys_na_entrada(entidade), entidade, versao)
        if arquivo is None:
            raise FileNotFoundError(
                f"sem planilha em s3://{datalakehouse.BUCKET}/"
                f"{eixo3.prefixo_entrada(entidade)}versao={versao or 'AAAA-MM-DD'}/"
            )
        conteudo = datalakehouse.ler_bytes(arquivo.key)
        eixo3.registros(conteudo, entidade, arquivo.versao)
        key = _key(datalakehouse.CAMADA_RAW, entidade, arquivo.versao, arquivo.extensao)
        datalakehouse.gravar_bytes_em_partes(conteudo, key)
        logging.info("%s %s copiado para %s", _LOG, arquivo.key, key)
        return {
            "entidade": entidade,
            "periodo": arquivo.versao,
            "tabela": eixo3.PLANILHAS[entidade].tabela,
            "arquivo": arquivo.key,
            "key_raw": key,
        }

    @task
    def raw_para_parquet(item: dict[str, Any]) -> dict[str, Any]:
        """Converte a aba da planilha em Parquet, toda coluna em texto."""
        entidade, versao = item["entidade"], item["periodo"]
        linhas, preenchidas = eixo3.registros(
            datalakehouse.ler_bytes(item["key_raw"]), entidade, versao
        )
        if entidade == eixo3.LEGISLACAO.entidade and (
            faltam := eixo3.ufs_sem_norma(linhas)
        ):
            logging.warning("%s UFs sem norma na planilha: %s", _LOG, faltam)
        dt_ingest = datetime.now(timezone.utc)
        key = _key(datalakehouse.CAMADA_STAGING, entidade, versao, "parquet")
        datalakehouse.gravar_parquet(linhas, key, dt_ingest=dt_ingest)
        return {
            **item,
            "linhas_origem": preenchidas,
            "key_staging": key,
            "dt_ingest": dt_ingest.isoformat(),
        }

    # Uma por vez: as duas gravam no mesmo controle de carga.
    @task(
        max_active_tis_per_dag=1,
        outlets=[
            _ASSET_STAGING,
            *(tabela(schemas.SCHEMA_SEEDS, p.tabela) for p in eixo3.PLANILHAS.values()),
            tabela(schemas.SCHEMA_SEEDS, seeds_carga.tabela_controle(_FONTE)),
        ],
    )
    def parquet_para_seeds(item: dict[str, Any]) -> None:
        """Substitui a versão em ``seeds`` e registra a conferência.

        Com ``linhas_esperadas``, a contagem é conferida antes do commit: se não
        bater com a planilha, a transação é desfeita e a carga anterior fica.
        """
        conn = get_postgres_conn()
        df = datalakehouse.ler_parquet(item["key_staging"])
        carregadas = seeds_carga.substituir_periodo(
            conn,
            df,
            schemas.SCHEMA_SEEDS,
            item["tabela"],
            eixo3.COLUNA_VERSAO,
            item["periodo"],
            linhas_esperadas=item["linhas_origem"],
        )
        cargas = [{**item, "linhas_parquet": len(df), "linhas_carregadas": carregadas}]
        seeds_carga.registrar_carga(conn, schemas.SCHEMA_SEEDS, _FONTE, cargas)
        seeds_carga.conferir_contagens(cargas)

    # Grupo mapeado, para o erro de uma planilha não parar a carga da outra.
    @task_group
    def por_planilha(entidade: str) -> None:
        parquet_para_seeds(raw_para_parquet(entrada_para_raw(entidade)))

    cargas = por_planilha.expand(entidade=listar_planilhas())
    cargas >> [publicar_linhagem(), falhar_se_algo_falhou()]


eixo3_planilhas_dag()

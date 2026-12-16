"""Fiação da ``legislacao_estadual_dag``, com as APIs e o MinIO falsos.

Como ``test_cultura_viva_dag.py``: a DAG importa a linhagem do OpenMetadata, que
só existe na imagem do Airflow, então estes testes rodam no ``docker_build``.
"""

import importlib.util
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import pytest

pytest.importorskip("airflow.sdk", reason="DAGs do Airflow 3: rodam dentro da imagem")

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("metadata") is None,
    reason="openmetadata-ingestion ausente: roda dentro da imagem do Airflow",
)

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

import cliente_legislacao_estadual as le  # noqa: E402
import datalakehouse  # noqa: E402

_ARQUIVO = (
    Path(__file__).resolve().parents[1]
    / "dags/data_ingest/legislacao_estadual/legislacao_estadual_dag.py"
)
_RUN = ("manual__2023-12-01T12:00:00+00:00", datetime(2023, 12, 1, tzinfo=timezone.utc))


@pytest.fixture(scope="module")
def dag() -> Any:
    bag = DagBag(str(_ARQUIVO), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    return bag.dags["legislacao_estadual_dag"]


def test_cada_estado_e_um_grupo_mapeado(dag: Any) -> None:
    # Num grupo mapeado a falha de um estado não para os outros.
    ordem = [f"por_estado.{t}" for t in ("extrair", "carregar_seeds")]
    ordem += ["por_estado.registrar_conferencia", "publicar_linhagem"]
    for anterior, seguinte in zip(ordem, ordem[1:]):
        assert seguinte in dag.get_task(anterior).downstream_task_ids
    assert dag.get_task("por_estado.extrair").get_closest_mapped_task_group() is not None
    assert dag.get_task("por_estado.carregar_seeds").max_active_tis_per_dag == 1
    # Sem a vigia, a publicar_linhagem deixaria verde o run com estado que falhou.
    vigia = dag.get_task("falhar_se_algo_falhou")
    assert vigia.trigger_rule == "one_failed"
    assert vigia.upstream_task_ids == {"por_estado.registrar_conferencia"}
    assert dag.max_active_runs == 1 and dag.schedule == "@monthly"


def test_cria_as_oito_tabelas_antes_de_ler_qualquer_api(dag: Any) -> None:
    # Sem a tabela de um sistema, a bronze dele falha e a silver_normas não roda.
    assert "listar_estados" in dag.get_task("criar_tabelas").downstream_task_ids
    criadas: dict[str, list[str]] = {}
    funcao = dag.get_task("criar_tabelas").python_callable
    with (
        patch.dict(funcao.__globals__, {"get_postgres_conn": lambda: "dsn"}),
        patch.object(
            funcao.__globals__["seeds_carga"],
            "garantir_tabela",
            lambda conn, schema, tabela, colunas: criadas.update({tabela: colunas}),
        ),
    ):
        funcao()
    assert set(criadas) == {s.tabela for s in le.SISTEMAS.values()}
    assert all({"_uf_ano", "dt_ingest"} <= set(c) for c in criadas.values())


def test_declara_as_oito_tabelas_e_o_controle(dag: Any) -> None:
    def nomes(task_id: str) -> str:
        saidas = dag.get_task(f"por_estado.{task_id}").outlets
        return " ".join(getattr(o, "name", str(o)) for o in saidas)

    for sistema in le.SISTEMAS.values():
        assert sistema.tabela in nomes("carregar_seeds")
    assert "legislacao_estadual_controle_carga" in nomes("registrar_conferencia")


def test_extrair_particiona_por_uf_e_ano_e_pula_ano_corrente_vazio(dag: Any) -> None:
    objetos: list[str] = []
    parquets: dict[str, list[dict[str, Any]]] = {}

    def responder(r: httpx.Request) -> httpx.Response:
        ano = 2022 if b"2022" in r.content else 2023
        campos = dict.fromkeys(le.SISTEMAS["pr"].campos)
        lista = [{**campos, "codigo": 1, "ano": 2022}] if ano == 2022 else []
        return httpx.Response(
            200,
            json={
                "sucesso": True,
                "lista": lista,
                "totalRegistrosSemLimitador": len(lista),
            },
        )

    cliente = le.ClienteHttp(httpx.MockTransport(responder), pausa_s=0)
    modulo = dag.get_task("por_estado.extrair").python_callable.__globals__
    with (
        patch.object(datalakehouse, "run_atual", return_value=_RUN),
        patch.object(
            datalakehouse,
            "gravar_bytes_em_partes",
            lambda corpo, key: objetos.append(key),
        ),
        patch.object(
            datalakehouse,
            "gravar_parquet",
            lambda linhas, key, dt_ingest: parquets.update({key: linhas}),
        ),
        patch.object(le, "ClienteHttp", lambda: cliente),
    ):
        cargas = modulo["_extrair"]("PR", [])

    assert [c["periodo"] for c in cargas] == ["PR_2022"]
    assert cargas[0]["linhas_origem"] == 1
    assert list(parquets) == [cargas[0]["key_staging"]]
    prefixo = "raw/legislacao_estadual/pr/uf=PR/ano=2022/"
    assert objetos[0].startswith(prefixo) and "pagina_0001" in objetos[0]
    assert objetos[1].startswith(prefixo) and objetos[1].endswith("_coleta.json")

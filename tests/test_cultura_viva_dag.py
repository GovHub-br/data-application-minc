"""Fiação da ``cultura_viva_dag``, com a API e o MinIO trocados por falsos.

Carrega a DAG de verdade (``airflow.sdk``, Airflow 3). A DAG importa a linhagem
do OpenMetadata, que só existe na imagem do Airflow: como em
``test_tainacan_dag.py``, estes testes são pulados no job ``test`` e rodam no
``docker_build``, que executa a suíte dentro da imagem.
"""

import importlib.util
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import pytest

pytest.importorskip("airflow.sdk", reason="DAGs do Airflow 3: rodam dentro da imagem")

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("metadata") is None,
    reason=(
        "openmetadata-ingestion ausente: a cultura_viva_dag importa a linhagem; "
        "roda dentro da imagem do Airflow (job docker_build)"
    ),
)

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

import cliente_cultura_viva as cv  # noqa: E402
import datalakehouse  # noqa: E402

_ARQUIVO = (
    Path(__file__).resolve().parents[1]
    / "dags"
    / "data_ingest"
    / "cultura_viva"
    / "cultura_viva_dag.py"
)
_RUN = ("manual__2026-12-01T12:00:00+00:00", datetime(2026, 12, 1, tzinfo=timezone.utc))


@pytest.fixture(scope="module")
def dag() -> Any:
    bag = DagBag(str(_ARQUIVO), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    return bag.dags["cultura_viva_dag"]


def test_ordem_das_tasks_e_agendamento(dag: Any) -> None:
    ordem = ["extrair", "carregar_seeds", "registrar_conferencia", "publicar_linhagem"]
    for anterior, seguinte in zip(ordem, ordem[1:]):
        assert seguinte in dag.get_task(anterior).downstream_task_ids
    assert dag.max_active_runs == 1
    # Sem a Variable dynamic_schedules, vale o padrão da DAG.
    assert dag.schedule == "@monthly"


def test_declara_a_tabela_e_o_controle(dag: Any) -> None:
    def nomes(task_id: str) -> str:
        return " ".join(getattr(o, "name", str(o)) for o in dag.get_task(task_id).outlets)

    assert "cultura_viva_pontos_de_cultura" in nomes("carregar_seeds")
    assert "cultura_viva_controle_carga" in nomes("registrar_conferencia")


class _MinioFalso:
    def __init__(self) -> None:
        self.objetos: dict[str, bytes] = {}
        self.parquets: dict[str, list[dict[str, Any]]] = {}

    def gravar_bytes_em_partes(self, conteudo: bytes, key: str) -> str:
        self.objetos[key] = conteudo
        return key

    def gravar_parquet(
        self, registros: list[dict[str, Any]], key: str, dt_ingest: Any = None
    ) -> list[str]:
        self.parquets[key] = registros
        return [key]


def _api(agentes: list[dict[str, Any]]) -> httpx.MockTransport:
    def responder(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("@count"):
            return httpx.Response(200, json=len(agentes))
        limite = int(request.url.params["@limit"])
        pagina = int(request.url.params["@page"])
        return httpx.Response(200, json=agentes[(pagina - 1) * limite : pagina * limite])

    return httpx.MockTransport(responder)


def test_extrair_grava_cada_pagina_no_raw_e_a_coleta_por_ultimo(
    dag: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cv, "POR_PAGINA", 2)
    monkeypatch.setattr(cv, "MINIMO_DE_PONTOS", 3)
    agentes = [
        {"id": i, "name": f"Ponto {i}", "type": {"id": 2, "name": "Coletivo"}}
        for i in range(1, 4)
    ]
    minio = _MinioFalso()
    transporte = _api(agentes)
    cliente_real = cv.ClienteCulturaViva
    with (
        patch.object(datalakehouse, "run_atual", return_value=_RUN),
        patch.object(
            datalakehouse, "gravar_bytes_em_partes", minio.gravar_bytes_em_partes
        ),
        patch.object(datalakehouse, "gravar_parquet", minio.gravar_parquet),
        patch.object(
            cv, "ClienteCulturaViva", lambda: cliente_real(transporte, pausa_s=0)
        ),
    ):
        resultado = dag.get_task("extrair").python_callable()

    keys = list(minio.objetos)
    assert keys[-1] == resultado["key_raw"] and keys[-1].endswith("/coleta.json")
    # A página vazia que encerra a paginação também fica no raw.
    assert [k.rsplit("/", 1)[1] for k in keys[:-1]] == [
        "pagina_0001.json",
        "pagina_0002.json",
        "pagina_0003.json",
    ]
    assert keys[0].startswith(
        "raw/cultura_viva/pontos_de_cultura/ano=2026/mes=12/dia=01/"
        "manual__2026-12-01T12_00_00_00_00/"
    )
    coleta = json.loads(minio.objetos[keys[-1]])
    assert coleta["total_antes"] == coleta["total_depois"] == coleta["agentes"] == 3
    assert resultado["linhas_origem"] == 3
    assert resultado["tabela"] == "cultura_viva_pontos_de_cultura"
    assert resultado["periodo"] == "6"
    linhas = minio.parquets[resultado["key_staging"]]
    assert [linha["id"] for linha in linhas] == ["1", "2", "3"]
    assert linhas[0]["_selo"] == "6"

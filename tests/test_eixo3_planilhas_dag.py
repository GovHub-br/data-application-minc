"""Fiação da ``eixo3_planilhas_dag``, com o MinIO falso.

Como ``test_cultura_viva_dag.py``: a DAG importa a linhagem do OpenMetadata, que
só existe na imagem do Airflow, então estes testes rodam no ``docker_build``. O que
grava no Postgres pede também ``TEST_POSTGRES_DSN``.
"""

import importlib.util
import io
import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

pytest.importorskip("airflow.sdk", reason="DAGs do Airflow 3: rodam dentro da imagem")
openpyxl = pytest.importorskip("openpyxl")

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("metadata") is None,
    reason="openmetadata-ingestion ausente: roda dentro da imagem do Airflow",
)

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

import cliente_eixo3_planilhas as eixo3  # noqa: E402
import datalakehouse  # noqa: E402
import schemas_minc  # noqa: E402

_ARQUIVO = (
    Path(__file__).resolve().parents[1] / "dags/data_ingest/eixo3/eixo3_planilhas_dag.py"
)
_PRE = "premiacoes_valor"
_ENTRADA = f"entrada/eixo3/{_PRE}/versao=2026-12-01/premios.xlsx"
_CAMINHO = ["entrada_para_raw", "raw_para_parquet", "parquet_para_seeds"]


@pytest.fixture(scope="module")
def dag() -> Any:
    bag = DagBag(str(_ARQUIVO), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    return bag.dags["eixo3_planilhas_dag"]


def _premios(*valores: tuple[int, int]) -> bytes:
    livro = openpyxl.Workbook()
    livro.active.title = "premios"
    livro.active.append(eixo3.PREMIACOES.colunas)
    for ano, valor in valores:
        livro.active.append([ano, f"Prêmio {ano}", valor, "https://exemplo.gov.br"])
    saida = io.BytesIO()
    livro.save(saida)
    return saida.getvalue()


@pytest.fixture
def minio(dag: Any, monkeypatch: pytest.MonkeyPatch) -> dict[str, bytes]:
    """O bucket num dicionário, e o contexto de um run manual sem parâmetros."""
    objetos: dict[str, bytes] = {}

    def gravar(partes: list[bytes], key: str) -> list[str]:
        objetos[key] = b"".join(partes)
        return [key]

    monkeypatch.setattr(
        datalakehouse,
        "listar_objetos",
        lambda prefixo: [{"Key": k} for k in objetos if k.startswith(prefixo)],
    )
    monkeypatch.setattr(datalakehouse, "ler_bytes", objetos.__getitem__)
    monkeypatch.setattr(datalakehouse, "_ler_corpo", objetos.__getitem__)
    monkeypatch.setattr(datalakehouse, "_gravar_partes", gravar)
    monkeypatch.setattr(datalakehouse, "limite_objeto_bytes", lambda: None)
    contexto = {
        "dag_run": SimpleNamespace(run_id="manual__1"),
        "params": {"entidades": [], "versao": ""},
    }
    modulo = dag.get_task("listar_planilhas").python_callable.__globals__
    monkeypatch.setitem(modulo, "get_current_context", lambda: contexto)
    return objetos


def _task(dag: Any, nome: str) -> Any:
    return dag.get_task(f"por_planilha.{nome}").python_callable


def test_ordem_e_tabelas_declaradas(dag: Any) -> None:
    ids = [f"por_planilha.{t}" for t in _CAMINHO] + ["publicar_linhagem"]
    for anterior, seguinte in zip(ids, ids[1:]):
        assert seguinte in dag.get_task(anterior).downstream_task_ids
    # Sem a vigia, a publicar_linhagem deixaria verde o run com planilha que falhou.
    vigia = dag.get_task("falhar_se_algo_falhou")
    assert vigia.trigger_rule == "one_failed"
    assert vigia.upstream_task_ids == {ids[2]}
    assert dag.get_task(ids[0]).get_closest_mapped_task_group() is not None
    assert dag.get_task(ids[2]).max_active_tis_per_dag == 1
    assert type(dag.timetable).__name__ == "NullTimetable" and dag.max_active_runs == 1
    nomes = " ".join(getattr(o, "name", str(o)) for o in dag.get_task(ids[2]).outlets)
    for tabela in (
        "eixo3_legislacao_planilha",
        "eixo3_premiacoes_valor",
        "eixo3_controle_carga",
    ):
        assert tabela in nomes


def test_so_carrega_o_que_esta_na_entrada(dag: Any, minio: dict[str, bytes]) -> None:
    listar = dag.get_task("listar_planilhas").python_callable
    minio["entrada/eixo3/legislacao_planilha/"] = b""  # pasta criada, sem arquivo
    with pytest.raises(FileNotFoundError, match="nenhuma planilha"):
        listar()
    minio[_ENTRADA] = _premios((2023, 30000))
    assert listar() == [_PRE]
    with pytest.raises(FileNotFoundError, match="legislacao_planilha"):
        _task(dag, "entrada_para_raw")("legislacao_planilha")


def test_planilha_errada_nao_chega_ao_raw(dag: Any, minio: dict[str, bytes]) -> None:
    minio[_ENTRADA] = _premios((2023, 30000), (2023, 10000))
    with pytest.raises(eixo3.PlanilhaInvalida):
        _task(dag, "entrada_para_raw")(_PRE)
    assert list(minio) == [_ENTRADA]


@pytest.fixture
def banco(dag: Any, monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    import psycopg2

    dsn = os.environ.get("TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("TEST_POSTGRES_DSN não definido — sem Postgres para testar")
    schema = f"teste_{uuid.uuid4().hex[:10]}"
    monkeypatch.setattr(schemas_minc, "SCHEMA_SEEDS", schema)
    modulo = dag.get_task("listar_planilhas").python_callable.__globals__
    monkeypatch.setitem(modulo, "get_postgres_conn", lambda: dsn)

    conn = psycopg2.connect(dsn)
    conn.autocommit = True

    def consultar(sql: str) -> list[tuple[Any, ...]]:
        with conn.cursor() as cursor:
            cursor.execute(sql.replace("seeds.", f'"{schema}".'))
            return list(cursor.fetchall())

    yield consultar
    with conn.cursor() as cursor:
        cursor.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    conn.close()


def test_da_entrada_ao_postgres_sem_duplicar(
    dag: Any, minio: dict[str, bytes], banco: Any
) -> None:
    def rodar() -> None:
        item = _PRE
        for nome in _CAMINHO:
            item = _task(dag, nome)(item)

    minio[_ENTRADA] = _premios((2019, 20000), (2023, 10000))
    rodar()
    minio[_ENTRADA] = _premios((2023, 30000))
    rodar()

    assert "raw/eixo3/premiacoes_valor/versao=2026-12-01/manual__1.xlsx" in minio
    assert banco(
        "SELECT ano, valor_premio_individual, versao FROM seeds.eixo3_premiacoes_valor"
    ) == [("2023", "30000", "2026-12-01")]
    assert banco(
        "SELECT entidade, periodo, linhas_origem, linhas_parquet, linhas_carregadas "
        "FROM seeds.eixo3_controle_carga"
    ) == [(_PRE, "2026-12-01", 1, 1, 1)]

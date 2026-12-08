"""Fiação da ``querido_diario_dag``, com a API, o MinIO e o Postgres trocados por falsos.

Carrega a DAG de verdade (``airflow.sdk``, Airflow 3). A DAG importa a linhagem
do OpenMetadata, que só existe na imagem do Airflow: como em
``test_tainacan_dag.py``, estes testes são pulados no job ``test`` e rodam no
``docker_build``, que executa a suíte dentro da imagem.

O que importa aqui: a coleta retoma pelo staging (não refaz mês fechado), uma
partição que falha não grava staging nem para as outras, só falha de rede é
tolerada e conta para "API fora", e a carga só leva ao banco o staging que o
controle ainda não tem, ou que foi regravado depois da carga.
"""

import importlib.util
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import pandas as pd
import pytest

pytest.importorskip("airflow.sdk", reason="DAGs do Airflow 3: rodam dentro da imagem")

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("metadata") is None,
    reason=(
        "openmetadata-ingestion ausente: a querido_diario_dag importa a linhagem; "
        "roda dentro da imagem do Airflow (job docker_build)"
    ),
)

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

import cliente_querido_diario as qd  # noqa: E402
import datalakehouse  # noqa: E402

_ARQUIVO = (
    Path(__file__).resolve().parents[1]
    / "dags"
    / "data_ingest"
    / "querido_diario"
    / "querido_diario_dag.py"
)
_RUN = "manual__2026-12-01T12:00:00+00:00"
_AGORA = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)
_PARAMS = {
    "temas": ["museu"],
    "anos": [2026],
    "refazer": False,
    "max_run_minutes": 10,
    "max_chamadas": 1_000,
    "pausa_s": 0,
}


@pytest.fixture(scope="module")
def dag() -> Any:
    bag = DagBag(str(_ARQUIVO), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    return bag.dags["querido_diario_dag"]


@pytest.fixture(scope="module")
def modulo(dag: Any) -> Any:
    """O módulo da DAG, para chamar as funções que as tasks embrulham."""
    return sys.modules[dag.get_task("coletar").python_callable.__module__]


def test_ordem_das_tasks_e_agendamento(dag: Any) -> None:
    ordem = ["coletar", "carregar_seeds", "conferir", "publicar_linhagem"]
    for anterior, seguinte in zip(ordem, ordem[1:]):
        assert seguinte in dag.get_task(anterior).downstream_task_ids
    assert dag.max_active_runs == 1
    # Sem a Variable dynamic_schedules, vale o padrão da DAG.
    assert dag.schedule == "@weekly"


def test_declara_a_tabela_e_o_controle(dag: Any) -> None:
    nomes = " ".join(
        getattr(o, "name", str(o)) for o in dag.get_task("carregar_seeds").outlets
    )
    assert all(f"querido_diario_{t}" in nomes for t in qd.TEMAS)
    assert "querido_diario_controle_carga" in nomes


class _MinioFalso:
    def __init__(self) -> None:
        self.objetos: dict[str, bytes] = {}
        self.parquets: dict[str, list[dict[str, Any]]] = {}
        self.quando: dict[str, datetime] = {}

    def gravar_bytes_em_partes(self, conteudo: bytes, key: str) -> str:
        self.objetos[key] = conteudo
        return key

    def gravar_parquet(
        self, registros: list[dict[str, Any]], key: str, dt_ingest: Any = None
    ) -> list[str]:
        self.parquets[key] = registros
        self.quando[key] = _AGORA
        return [key]

    def listar_objetos(self, prefixo: str) -> list[dict[str, Any]]:
        return [
            {"Key": k, "LastModified": self.quando[k]}
            for k in self.parquets
            if k.startswith(prefixo)
        ]

    def ler_parquet(self, key: str) -> pd.DataFrame:
        registros = self.parquets[key]
        df = pd.DataFrame(registros) if registros else pd.DataFrame()
        df["dt_ingest"] = _AGORA.isoformat()
        return df

    def ler_bytes(self, key: str) -> bytes:
        return self.objetos[key]


def _api(*falha_em: str, status: int = 400) -> httpx.MockTransport:
    """Dois diários em cada mês; os meses ``falha_em`` (AAAA-MM) respondem ``status``."""

    def responder(request: httpx.Request) -> httpx.Response:
        desde = request.url.params["published_since"]
        if any(desde.startswith(m) for m in falha_em):
            return httpx.Response(status)
        dia = date.fromisoformat(desde)
        diarios = [
            {
                "territory_id": "3550308",
                "date": dia.isoformat(),
                "url": f"https://exemplo/{dia}/{i}.pdf",
                "scraped_at": "2026-01-01T00:00:00",
                "excerpts": ["museu municipal"],
            }
            for i in range(2)
        ]
        return httpx.Response(200, json={"total_gazettes": 2, "gazettes": diarios})

    return httpx.MockTransport(responder)


def _patches(minio: _MinioFalso, transporte: httpx.MockTransport) -> Any:
    cliente_real = qd.ClienteQueridoDiario
    return (
        patch.object(
            datalakehouse, "gravar_bytes_em_partes", minio.gravar_bytes_em_partes
        ),
        patch.object(datalakehouse, "gravar_parquet", minio.gravar_parquet),
        patch.object(datalakehouse, "listar_objetos", minio.listar_objetos),
        patch.object(datalakehouse, "ler_parquet", minio.ler_parquet),
        patch.object(datalakehouse, "ler_bytes", minio.ler_bytes),
        patch.object(
            qd,
            "ClienteQueridoDiario",
            lambda pausa_s=0: cliente_real(transporte, pausa_s=0),
        ),
    )


def _com(patches: Any) -> Any:
    from contextlib import ExitStack

    pilha = ExitStack()
    for p in patches:
        pilha.enter_context(p)
    return pilha


def test_coleta_grava_raw_coleta_e_staging_e_retoma(modulo: Any) -> None:
    minio = _MinioFalso()
    with _com(_patches(minio, _api())):
        primeiro = modulo._coletar(_PARAMS, _RUN, _AGORA)
        segundo = modulo._coletar(_PARAMS, "manual__segundo", _AGORA)

    # 2026 tem 12 meses: todos coletados, cada um com uma página.
    assert primeiro["coletadas"] == 12 and primeiro["falhas"] == 0
    assert primeiro["diarios"] == 24 and primeiro["chamadas"] == 12
    key = qd.key_staging(qd.Particao(2026, 3, "museu"), _RUN)
    assert [linha["_mes"] for linha in minio.parquets[key]] == ["2026-03"] * 2
    coleta = json.loads(minio.objetos[qd.key_coleta(qd.Particao(2026, 3, "museu"), _RUN)])
    assert coleta["total"] == coleta["diarios"] == 2
    # Coletados em 01/12, os meses até agosto já tinham 90 dias de fim e
    # fecharam; o segundo run refaz só os abertos, de setembro a dezembro.
    assert segundo["pendentes_no_inicio"] == 4
    assert segundo["nunca_coletadas_no_inicio"] == 0


def test_particao_que_falha_nao_grava_staging_e_as_outras_seguem(modulo: Any) -> None:
    minio = _MinioFalso()
    with _com(_patches(minio, _api("2026-03"))):
        resumo = modulo._coletar(_PARAMS, _RUN, _AGORA)
    assert resumo["coletadas"] == 11 and resumo["falhas"] == 1
    assert "museu/2026-03" in resumo["exemplos_de_falha"][0]
    assert qd.key_staging(qd.Particao(2026, 3, "museu"), _RUN) not in minio.parquets
    # A que falhou continua nunca coletada: é o que diz se a primeira carga acabou.
    assert resumo["nunca_coletadas_no_fim"] == 1


def test_erro_permanente_nao_para_a_coleta_nem_e_tolerado(modulo: Any) -> None:
    # Seis meses com 400: não é a API fora, a coleta segue até o fim, e o run
    # fica vermelho mesmo abaixo do limite de falhas de rede.
    meses = [f"2026-{m:02d}" for m in range(1, 7)]
    minio = _MinioFalso()
    with _com(_patches(minio, _api(*meses))):
        resumo = modulo._coletar(_PARAMS, _RUN, _AGORA)
    assert resumo["parada"] == "fim" and resumo["coletadas"] == 6
    assert resumo["falhas_permanentes"] == 6 and resumo["falhas_de_rede"] == 0
    with pytest.raises(Exception, match="não é de rede"):
        modulo._veredito(resumo, _CARGA_OK)


def test_cinco_falhas_de_rede_seguidas_param_a_coleta(
    modulo: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    import retry_helpers

    monkeypatch.setattr(retry_helpers.time, "sleep", lambda _s: None)
    meses = [f"2026-{m:02d}" for m in range(1, 7)]
    minio = _MinioFalso()
    with _com(_patches(minio, _api(*meses, status=503))):
        resumo = modulo._coletar(_PARAMS, _RUN, _AGORA)
    assert resumo["parada"] == "5 falhas de rede seguidas"
    assert resumo["falhas_de_rede"] == 5 and resumo["coletadas"] == 0


def test_conferencia_que_nao_fecha_e_tentada_de_novo_no_run(modulo: Any) -> None:
    # Março declara 3 na primeira coleta e manda 2 (um diário indexado no meio
    # da paginação); na segunda, fecha.
    declarou: list[int] = []

    def responder(request: httpx.Request) -> httpx.Response:
        desde = request.url.params["published_since"]
        diarios = [
            {"territory_id": "1", "url": f"u/{desde}/{i}", "scraped_at": "s"}
            for i in range(2)
        ]
        total = 2
        if desde.startswith("2026-03") and not declarou:
            declarou.append(3)
            total = 3
        return httpx.Response(200, json={"total_gazettes": total, "gazettes": diarios})

    minio = _MinioFalso()
    with _com(_patches(minio, httpx.MockTransport(responder))):
        resumo = modulo._coletar(_PARAMS, _RUN, _AGORA)
    assert resumo["coletadas"] == 12 and resumo["falhas"] == 0
    marco = qd.Particao(2026, 3, "museu")
    segunda = _RUN + modulo._SEGUNDA_TENTATIVA
    assert qd.key_staging(marco, segunda) in minio.parquets
    assert qd.key_staging(marco, _RUN) not in minio.parquets
    assert qd.key_coleta_do_staging(qd.key_staging(marco, segunda)) in minio.objetos


def test_coletar_usa_a_hora_real_e_nao_a_data_do_run(dag: Any, modulo: Any) -> None:
    # Um clear em dezembro de um run de março: o mês vai até hoje, não até março.
    vistos: list[datetime] = []
    with (
        patch.object(modulo, "_params", return_value=_PARAMS),
        patch.object(
            datalakehouse,
            "run_atual",
            return_value=(_RUN, datetime(2026, 3, 15, tzinfo=timezone.utc)),
        ),
        patch.object(modulo, "_coletar", lambda p, r, agora: vistos.append(agora)),
    ):
        dag.get_task("coletar").python_callable()
    assert vistos[0] > datetime(2026, 3, 16, tzinfo=timezone.utc)


def test_carga_leva_so_o_staging_que_o_controle_nao_tem(modulo: Any) -> None:
    minio = _MinioFalso()
    params = {**_PARAMS, "anos": [2026], "temas": ["museu"]}
    with _com(_patches(minio, _api())):
        modulo._coletar(params, _RUN, _AGORA)

    marco = qd.Particao(2026, 3, "museu")
    ja = {
        ("museu", f"2026-{m:02d}"): (
            qd.key_staging(qd.Particao(2026, m, "museu"), _RUN),
            _AGORA,
            2,
        )
        for m in range(1, 13)
        if m != 3
    }
    # Abril foi regravado na mesma key depois da carga (clear do coletar).
    abril = qd.key_staging(qd.Particao(2026, 4, "museu"), _RUN)
    minio.quando[abril] = _AGORA + timedelta(hours=1)
    substituidas: list[tuple[str, int]] = []
    registradas: list[dict[str, Any]] = []

    def substituir(
        conn: str,
        df: pd.DataFrame,
        schema: str,
        tabela: str,
        coluna: str,
        periodo: str,
        linhas_esperadas: int | None = None,
    ) -> int:
        assert (schema, tabela, coluna) == (
            "seeds",
            "querido_diario_museu",
            "_mes",
        )
        assert list(df.columns) == [*qd.COLUNAS, "dt_ingest"]
        substituidas.append((periodo, len(df)))
        return len(df)

    with (
        _com(_patches(minio, _api())),
        patch.object(modulo, "_ja_carregadas", return_value=ja),
        patch.object(modulo, "get_postgres_conn", return_value="postgres://falso"),
        patch.object(modulo.seeds_carga, "substituir_periodo", substituir),
        patch.object(
            modulo.seeds_carga,
            "registrar_carga",
            lambda conn, schema, fonte, cargas: registradas.extend(cargas),
        ),
    ):
        resumo = modulo._carregar(float("inf"))

    assert substituidas == [(marco.periodo, 2), ("2026-04", 2)]
    assert resumo["carregadas"] == 2 and not resumo["divergentes"]
    assert (
        registradas[0]["entidade"] == "museu" and registradas[0]["periodo"] == "2026-03"
    )
    assert registradas[0]["linhas_origem"] == 2
    assert registradas[0]["key_raw"] == qd.key_coleta(marco, _RUN)


def test_coleta_vazia_nao_esvazia_mes_que_tinha_diarios(modulo: Any) -> None:
    # A API devolveu zero duas vezes (zero confirmado) para um mês que o banco
    # tem com 30 diários: a carga falha e o banco fica como estava.
    vazio = pd.DataFrame(columns=[*qd.COLUNAS, "dt_ingest"])
    particao = qd.Particao(2024, 3, "museu")
    staging = qd.Staging(particao, qd.key_staging(particao, _RUN), _AGORA)
    substituidas: list[str] = []
    with (
        patch.object(modulo.datalakehouse, "ler_parquet", return_value=vazio),
        patch.object(
            modulo.seeds_carga,
            "substituir_periodo",
            lambda *a, **k: substituidas.append(a[5]) or 0,
        ),
    ):
        with pytest.raises(modulo.MesEsvaziou, match="30 diário"):
            modulo._carga(particao, staging, "postgres://falso", antes=30)
    assert not substituidas


def test_carga_que_falha_pinta_o_run(modulo: Any) -> None:
    with pytest.raises(Exception, match="carga"):
        modulo._veredito(
            _coleta(),
            {
                **_CARGA_OK,
                "falhas": 1,
                "exemplos_de_falha": ["museu/2024-03: MesEsvaziou: ..."],
            },
        )


def _coleta(**extra: Any) -> dict[str, Any]:
    base = {
        "tentadas": 100,
        "falhas": 0,
        "falhas_de_rede": 0,
        "falhas_permanentes": 0,
        "exemplos_de_falha": [],
        "restantes": 0,
        "nunca_coletadas_no_fim": 0,
        "parada": "fim",
    }
    return {**base, **extra}


_CARGA_OK: dict[str, Any] = {"falhas": 0, "exemplos_de_falha": [], "divergentes": []}


def test_falha_de_rede_abaixo_do_tolerado_nao_pinta_o_run(modulo: Any) -> None:
    modulo._veredito(_coleta(falhas=3, falhas_de_rede=3), _CARGA_OK)


def test_falha_de_rede_acima_do_tolerado_pinta_o_run(modulo: Any) -> None:
    # 8 de 12, como no run de 07/12/2026: passa de 10? Não; de 5% de 12? Sim,
    # mas o mínimo é 10. 11 de 12 passa.
    modulo._veredito(_coleta(tentadas=12, falhas=8, falhas_de_rede=8), _CARGA_OK)
    with pytest.raises(Exception, match="falharam na rede"):
        modulo._veredito(_coleta(tentadas=12, falhas=11, falhas_de_rede=11), _CARGA_OK)
    with pytest.raises(Exception, match="falharam na rede"):
        modulo._veredito(_coleta(tentadas=1_000, falhas=51, falhas_de_rede=51), _CARGA_OK)


def test_conferencia_que_nao_fecha_pinta_o_run_sempre(modulo: Any) -> None:
    with pytest.raises(Exception, match="conferência"):
        modulo._veredito(_coleta(falhas=1, falhas_permanentes=1), _CARGA_OK)


def test_api_fora_pinta_o_run_mesmo_com_poucas_tentativas(modulo: Any) -> None:
    with pytest.raises(Exception, match="falhas de rede seguidas"):
        modulo._veredito(
            _coleta(
                tentadas=5,
                falhas=5,
                falhas_de_rede=5,
                parada="5 falhas de rede seguidas",
            ),
            _CARGA_OK,
        )


def test_carga_que_diverge_pinta_o_run(modulo: Any) -> None:
    with pytest.raises(Exception, match="diverge"):
        modulo._veredito(
            _coleta(), {**_CARGA_OK, "divergentes": ["museu/2024-03: 2/2/1"]}
        )

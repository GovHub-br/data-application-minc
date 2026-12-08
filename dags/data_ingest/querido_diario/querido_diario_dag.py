"""Diários oficiais municipais do Querido Diário, para o Resultado 5 do Eixo 3.

Busca na API do Querido Diário (``cliente_querido_diario``, onde estão os temas,
os limites da API e o que se sabe do dado) os 13 temas de patrimônio do
Resultado 5, mês a mês, de 2015 até o mês corrente. Segue o caminho de seeds
do ADR 0012::

    /gazettes?querystring=<tema>&published_since=...&published_until=...
          ─▶ raw/querido_diario/<tema>/ano=AAAA/mes=MM/<run>/pagina_NNNN.json
             raw/querido_diario/<tema>/ano=AAAA/mes=MM/<run>/coleta.json
          ─▶ staging/querido_diario/<tema>/ano=AAAA/mes=MM/<run>.parquet
          ─▶ Postgres seeds.querido_diario_<tema>

**Partição e retomada.** A unidade é um tema num mês. O ``coletar`` grava as
páginas, confere, e só então grava o ``coleta.json`` e o Parquet: o staging é
a marca de partição concluída. Cada run começa pelo que já está no staging:
coleta de novo os meses ainda abertos (coletados há menos de 90 dias do fim do
mês, porque o Querido Diário indexa diário atrasado) e segue pelos nunca
coletados, do mais antigo ao mais novo, até ``max_run_minutes`` ou
``max_chamadas``. O que sobra fica para o próximo run. "Hoje" é a hora real da
coleta, não o ``logical_date`` do run: um clear dias depois coleta o mês até
o dia em que roda, e não até o dia do run original.

**Primeira carga.** São 13 temas em uns 144 meses, perto de 1.900 partições.
Em 02/12/2026 um run de 100 minutos coletou 252 (2015 e o começo de 2016, a
maioria com uma página só); os anos recentes têm mais páginas por mês. Conte
com 8 a 10 runs: dispare à mão até o log do ``conferir`` dizer "0 partição(ões)
nunca coletada(s)". Depois, cada run semanal refaz só os meses abertos: os últimos
quatro, uns 52 com os 13 temas.

**Carga.** ``carregar_seeds`` carrega toda partição cujo staging mais recente
ainda não está em ``seeds.querido_diario_controle_carga`` (``entidade`` é o
tema, ``periodo`` o mês): na tabela do tema, ``DELETE`` do mês e ``COPY`` na
mesma transação, com ``_mes`` (``AAAA-MM``) como período. Uma tabela por tema,
como pede a issue 219: os temas se sobrepõem (o mesmo diário aparece em mais
de um) e são lidos um a um pelo Eixo 3. Reexecutar não duplica, e uma carga
que falhou é refeita no run seguinte. Um staging regravado (clear do
``coletar`` depois da carga) é carregado de novo, porque a hora de gravação
passou da que o controle registrou. Coleta vazia não substitui um mês que o
banco tem com diários: diário publicado não some do índice, então é a API
errando, e a carga da partição falha (``MesEsvaziou``). A conferência (total
da API, linhas do Parquet e do banco) vai para a mesma tabela de controle. A
carga é rápida: 252 partições em 20 segundos.

**Falhas.** Uma partição que falha não grava staging e volta no próximo run;
as outras seguem. Falha de rede (``cliente_querido_diario.falha_de_rede``) custa
uns 3 minutos de novas tentativas (5, 25 e 125 segundos de espera). Partição
que não fecha a conferência é coletada de novo uma vez, no mesmo run, antes de
contar como falha: num mês aberto, um diário indexado entre duas páginas muda o
total sem haver nada errado. O ``conferir`` deixa o run vermelho quando:
alguma partição falhou por erro que não é de rede (conferência que não fechou
duas vezes, 400, 403, resposta em outro formato, gravação no MinIO), porque
esse erro se repete no run seguinte; as falhas de rede passam do tolerado
(``cliente_querido_diario.excedeu_falhas``: 10, ou 5% das tentadas); cinco
falhas de rede seguidas pararam a coleta (a API está fora); ou a carga falhou
ou divergiu. Falha de rede abaixo do tolerado só vai para o log.

**Limites.** ``total_gazettes`` satura em 10.000; o mês com mais de mil diários
é dividido ao meio até caber. O índice repete diário recoletado (mesma
``url``, outro ``scraped_at``) e devolve o diário de associação de municípios
uma vez por município (mesma ``url``, outro ``territory_id``): entram como
vieram, e deduplicar é da silver. O que o Querido Diário indexa depois que um
mês fechou não entra, como o município que passa a ser coberto com anos de
diários para trás: uma vez por ano, rode com ``refazer``, recortando por
``anos``. Se o recorte não couber num run, dispare de novo com os mesmos
parâmetros: ``refazer`` segue da coleta mais antiga para a mais nova, e o run
seguinte continua pelo que ainda não foi refeito.

Semanal por padrão, domingo à 00:00 (Variable ``dynamic_schedules``). Conexões
``minio_datalakehouse`` e a do Postgres de ``get_postgres_conn``.
"""

import json
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

import cliente_querido_diario as qd
import datalakehouse
import schemas_minc as schemas
import seeds_carga
from openmetadata.lineage import publicar_linhagem, tabela
from postgres_helpers import get_postgres_conn
from schedule_loader import get_dynamic_schedule

_LOG = "[querido_diario_dag.py]"
_FONTE = schemas.FONTE_QUERIDO_DIARIO
_ASSET_STAGING = datalakehouse.asset(f"{datalakehouse.CAMADA_STAGING}/{_FONTE}/")
# Com folga para o execution_timeout de 2 h: o prazo só é checado entre
# partições, e uma partição com novas tentativas passa de 10 minutos.
_MAX_RUN_MINUTES = 100
_FALHAS_SEGUIDAS = 5
_EXEMPLOS = 20
_LOTE_CONTROLE = 100
# Sufixo do run_id na segunda tentativa de uma partição que não fechou a
# conferência: as keys da segunda tentativa não sobrescrevem as da primeira.
_SEGUNDA_TENTATIVA = "__2"
_PARADA_API_FORA = f"{_FALHAS_SEGUIDAS} falhas de rede seguidas"

default_args = {
    "owner": "MinC",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


def _params() -> dict[str, Any]:
    return dict(get_current_context()["params"])


def _stagings() -> dict[qd.Particao, qd.Staging]:
    lista, problemas = qd.stagings(datalakehouse.listar_objetos(qd.prefixo_staging()))
    if problemas:
        # Parte faltando: a partição conta como não coletada e volta a ser coletada.
        logging.warning(
            "%s %d staging(s) com parte faltando ficaram de fora (ex.: %s)",
            _LOG,
            len(problemas),
            sorted(problemas)[0],
        )
    return lista


def _coletar_particao(
    cliente: qd.ClienteQueridoDiario, particao: qd.Particao, run_id: str, agora: datetime
) -> int:
    """Coleta uma partição e, se a conferência não fechar, tenta mais uma vez."""
    try:
        return _gravar_particao(cliente, particao, run_id, agora)
    except qd.ColetaInconsistente as exc:
        logging.warning("%s %s; coletando a partição de novo", _LOG, exc)
        return _gravar_particao(cliente, particao, run_id + _SEGUNDA_TENTATIVA, agora)


def _gravar_particao(
    cliente: qd.ClienteQueridoDiario, particao: qd.Particao, run_id: str, agora: datetime
) -> int:
    """Coleta, confere e grava uma partição: páginas, ``coleta.json`` e Parquet."""

    def gravar_pagina(pagina: qd.Pagina, numero: int) -> str:
        key = qd.key_pagina(particao, run_id, numero)
        datalakehouse.gravar_bytes_em_partes(pagina.corpo, key)
        return key

    coleta, linhas = qd.coletar(cliente, particao, agora.date(), gravar_pagina)
    resumo = json.dumps(coleta.resumo(), ensure_ascii=False, indent=1)
    datalakehouse.gravar_bytes_em_partes(resumo.encode(), qd.key_coleta(particao, run_id))
    datalakehouse.gravar_parquet(
        linhas, qd.key_staging(particao, run_id), dt_ingest=datetime.now(timezone.utc)
    )
    return coleta.total


def _coletar(params: dict[str, Any], run_id: str, agora: datetime) -> dict[str, Any]:
    prazo = time.monotonic() + 60 * min(int(params["max_run_minutes"]), _MAX_RUN_MINUTES)
    max_chamadas = int(params["max_chamadas"])
    coletadas = {p: s.gravado_em for p, s in _stagings().items()}
    pendentes = qd.a_coletar(
        agora.date(), coletadas, params["temas"], params["anos"], bool(params["refazer"])
    )
    nunca = sum(1 for p in pendentes if p not in coletadas)
    logging.info(
        "%s %d partição(ões) a coletar, %d nunca coletada(s)", _LOG, len(pendentes), nunca
    )
    feitas, diarios, falhas, seguidas, de_rede = 0, 0, [], 0, 0
    coletadas_agora: set[qd.Particao] = set()
    parada = "fim"
    with qd.ClienteQueridoDiario(pausa_s=float(params["pausa_s"])) as cliente:
        for particao in pendentes:
            if time.monotonic() >= prazo:
                parada = "max_run_minutes"
                break
            if cliente.chamadas >= max_chamadas:
                parada = "max_chamadas"
                break
            try:
                diarios += _coletar_particao(cliente, particao, run_id, agora)
            except Exception as exc:
                # A partição fica sem staging e volta no próximo run; as outras
                # seguem. Só falha de rede conta para "API fora": um erro
                # permanente se repetiria nas mesmas partições a cada run e
                # pararia a coleta sempre no mesmo lugar.
                falhas.append(f"{particao.chave}: {type(exc).__name__}: {exc}"[:300])
                logging.warning("%s %s", _LOG, falhas[-1])
                if not qd.falha_de_rede(exc):
                    continue
                de_rede += 1
                seguidas += 1
                if seguidas >= _FALHAS_SEGUIDAS:
                    parada = _PARADA_API_FORA
                    break
                continue
            seguidas = 0
            feitas += 1
            coletadas_agora.add(particao)
            if feitas % 50 == 0:
                logging.info(
                    "%s %d de %d partições, %d chamadas",
                    _LOG,
                    feitas,
                    len(pendentes),
                    cliente.chamadas,
                )
        chamadas = cliente.chamadas
    resumo = {
        "pendentes_no_inicio": len(pendentes),
        "nunca_coletadas_no_inicio": nunca,
        "coletadas": feitas,
        "diarios": diarios,
        "chamadas": chamadas,
        "tentadas": feitas + len(falhas),
        "falhas": len(falhas),
        "falhas_de_rede": de_rede,
        "falhas_permanentes": len(falhas) - de_rede,
        "exemplos_de_falha": falhas[:_EXEMPLOS],
        "restantes": len(pendentes) - feitas - len(falhas),
        # Inclui as que falharam neste run: é o número que diz se a primeira
        # carga terminou (no recorte de temas e anos do run).
        "nunca_coletadas_no_fim": sum(
            1 for p in pendentes if p not in coletadas and p not in coletadas_agora
        ),
        "parada": parada,
    }
    logging.info("%s coleta: %s", _LOG, resumo)
    return resumo


def _ja_carregadas(conn_str: str) -> dict[tuple[str, str], tuple[str, datetime, int]]:
    """``(tema, mês) -> (key_staging, dt_ingest, linhas_carregadas)`` do controle."""
    import psycopg2

    controle = f"{schemas.SCHEMA_SEEDS}.{seeds_carga.tabela_controle(_FONTE)}"
    with psycopg2.connect(conn_str) as conn, conn.cursor() as cursor:
        cursor.execute("SELECT to_regclass(%s)", (controle,))
        existe = cursor.fetchone()
        if not existe or existe[0] is None:
            return {}
        cursor.execute(
            "SELECT entidade, periodo, key_staging, dt_ingest, linhas_carregadas "
            f"FROM {controle} WHERE linhas_origem = linhas_carregadas"  # noqa: S608
        )
        return {
            (str(e), str(p)): (str(k), d, int(n)) for e, p, k, d, n in cursor.fetchall()
        }


def _carregado(staging: qd.Staging, controle: tuple[str, datetime, int] | None) -> bool:
    """Se o controle já tem este staging, e não uma versão anterior dele.

    A key só depende de tema, mês e ``run_id``: um clear do ``coletar`` depois
    da carga regrava o Parquet na mesma key. A hora de gravação é o que mostra
    que ele mudou (``dt_ingest`` do controle é a do staging carregado).
    """
    if controle is None:
        return False
    key, dt_ingest, _ = controle
    return key == staging.key and staging.gravado_em <= dt_ingest


class MesEsvaziou(Exception):
    """Coleta vazia para um mês que o banco tem com diários: não substitui."""


def _carga(
    particao: qd.Particao, staging: qd.Staging, conn_str: str, antes: int = 0
) -> dict[str, Any]:
    """Substitui o mês no banco pelo staging e devolve a linha do controle.

    ``antes`` é quantos diários o controle registra para o mês. Diário publicado
    não some do Querido Diário, então uma coleta vazia para um mês que tinha
    diários é a API errando (mesmo com o zero confirmado por segunda consulta):
    a carga falha, o banco fica com a coleta anterior e o run fica vermelho.
    """
    df = datalakehouse.ler_parquet(staging.key)
    if df.empty and antes:
        raise MesEsvaziou(
            f"a coleta veio vazia e o banco tem {antes} diário(s) do mês; mantida a "
            "carga anterior. Confira a API e rode com refazer no tema e no ano"
        )
    # Partição sem diário vira Parquet só com dt_ingest: as colunas vêm daqui,
    # para o DELETE do período valer também quando o mês esvaziou.
    df = df.reindex(columns=[*qd.COLUNAS, "dt_ingest"])
    key_coleta = qd.key_coleta_do_staging(staging.key)
    total = int(json.loads(datalakehouse.ler_bytes(key_coleta))["total"])
    carregadas = seeds_carga.substituir_periodo(
        conn_str,
        df,
        schemas.SCHEMA_SEEDS,
        qd.tabela_seeds(particao.tema),
        qd.COLUNA_MES,
        particao.periodo,
        linhas_esperadas=len(df),
    )
    return {
        "fonte": _FONTE,
        "entidade": particao.tema,
        "periodo": particao.periodo,
        "tabela": qd.tabela_seeds(particao.tema),
        "arquivo": f"{qd.URL_API}/gazettes",
        "linhas_origem": total,
        "linhas_parquet": len(df),
        "linhas_carregadas": carregadas,
        "key_raw": key_coleta,
        "key_staging": staging.key,
        "dt_ingest": staging.gravado_em.isoformat(),
    }


def _carregar(prazo: float) -> dict[str, Any]:
    conn_str = get_postgres_conn()
    feitas = _ja_carregadas(conn_str)
    pendentes = [
        (p, s)
        for p, s in sorted(_stagings().items())
        if not _carregado(s, feitas.get((p.tema, p.periodo)))
    ]
    cargas: list[dict[str, Any]] = []
    lote: list[dict[str, Any]] = []
    falhas: list[str] = []
    for particao, staging in pendentes:
        if time.monotonic() >= prazo:
            break
        try:
            anterior = feitas.get((particao.tema, particao.periodo))
            carga = _carga(particao, staging, conn_str, anterior[2] if anterior else 0)
        except Exception as exc:
            falhas.append(f"{particao.chave}: {type(exc).__name__}: {exc}"[:300])
            logging.warning("%s %s", _LOG, falhas[-1])
            continue
        cargas.append(carga)
        lote.append(carga)
        # O controle sai em lotes: uma queda no meio perde no máximo um lote, que
        # volta a ser carregado (DELETE + COPY, sem duplicar) no próximo run.
        if len(lote) >= _LOTE_CONTROLE:
            seeds_carga.registrar_carga(conn_str, schemas.SCHEMA_SEEDS, _FONTE, lote)
            lote = []
    if lote:
        seeds_carga.registrar_carga(conn_str, schemas.SCHEMA_SEEDS, _FONTE, lote)
    divergentes = [
        f"{c['entidade']}/{c['periodo']}: "
        f"{c['linhas_origem']}/{c['linhas_parquet']}/{c['linhas_carregadas']}"
        for c in cargas
        if not c["linhas_origem"] == c["linhas_parquet"] == c["linhas_carregadas"]
    ]
    resumo = {
        "pendentes_no_inicio": len(pendentes),
        "carregadas": len(cargas),
        "linhas": sum(c["linhas_carregadas"] for c in cargas),
        "falhas": len(falhas),
        "exemplos_de_falha": falhas[:_EXEMPLOS],
        "divergentes": divergentes[:_EXEMPLOS],
        "restantes": len(pendentes) - len(cargas) - len(falhas),
    }
    logging.info("%s carga: %s", _LOG, resumo)
    return resumo


def _veredito(coleta: dict[str, Any], carga: dict[str, Any]) -> None:
    """Loga o resumo e falha se algo não pode passar em silêncio.

    Falha de rede abaixo do tolerado (``qd.excedeu_falhas``) só vai para o log:
    a partição volta no próximo run. Falha que não é de rede, cinco falhas de
    rede seguidas e carga que falhou ou divergiu deixam o run vermelho sempre.
    """
    logging.info(
        "%s %d partição(ões) nunca coletada(s) no recorte do run",
        _LOG,
        coleta["nunca_coletadas_no_fim"],
    )
    if coleta["restantes"]:
        logging.info(
            "%s parou por %s: %d partição(ões) ficam para o próximo run",
            _LOG,
            coleta["parada"],
            coleta["restantes"],
        )
    rede = coleta["falhas_de_rede"]
    motivos = []
    if coleta["falhas_permanentes"]:
        motivos.append(
            f"{coleta['falhas_permanentes']} partição(ões) falharam por erro que não "
            "é de rede (conferência que não fechou, status 4xx, formato, gravação)"
        )
    if coleta["parada"] == _PARADA_API_FORA:
        motivos.append(f"a coleta parou em {_PARADA_API_FORA}")
    elif qd.excedeu_falhas(coleta["tentadas"], rede):
        motivos.append(f"{rede} de {coleta['tentadas']} partições falharam na rede")
    elif rede:
        logging.warning(
            "%s %d partição(ões) falharam na rede, abaixo do tolerado; voltam no "
            "próximo run",
            _LOG,
            rede,
        )
    if motivos and coleta["exemplos_de_falha"]:
        motivos.append(f"exemplos: {coleta['exemplos_de_falha']}")
    if carga["falhas"]:
        motivos.append(
            f"{carga['falhas']} partição(ões) falharam na carga: "
            f"{carga['exemplos_de_falha']}"
        )
    if carga["divergentes"]:
        motivos.append(
            "contagem diverge da origem (origem/parquet/banco): "
            f"{carga['divergentes']}"
        )
    if motivos:
        raise AirflowFailException("; ".join(motivos))


@dag(
    dag_id="querido_diario_dag",
    schedule=get_dynamic_schedule("querido_diario_dag", default="@weekly"),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "temas": Param(
            [],
            type="array",
            items={"type": "string", "enum": list(qd.TEMAS)},
            title="Temas",
            description="Vazio: os 13 temas do Resultado 5.",
        ),
        "anos": Param(
            [],
            type="array",
            items={"type": "integer", "minimum": qd.ANO_INICIAL},
            title="Anos",
            description=f"Vazio: de {qd.ANO_INICIAL} ao ano corrente.",
        ),
        "refazer": Param(
            False,
            type="boolean",
            title="Coletar de novo os meses fechados",
            description="Com temas e anos, refaz só esse recorte.",
        ),
        "max_run_minutes": Param(
            100,
            type="integer",
            minimum=1,
            maximum=_MAX_RUN_MINUTES,
            title="Minutos de coleta antes de parar",
        ),
        "max_chamadas": Param(
            3_000,
            type="integer",
            minimum=1,
            title="Chamadas à API antes de parar",
        ),
        "pausa_s": Param(
            qd.PAUSA_ENTRE_CHAMADAS_S,
            type="number",
            minimum=0.5,
            title="Segundos entre chamadas à API",
        ),
    },
    tags=["minc", "querido_diario", "eixo_3", "datalakehouse", "seeds"],
    doc_md=__doc__,
)
def querido_diario_dag() -> None:
    """Diários oficiais municipais dos temas de patrimônio no schema seeds."""

    @task(execution_timeout=timedelta(hours=2))
    def coletar() -> dict[str, Any]:
        """Coleta as partições pendentes no raw e no staging, até o limite do run."""
        # Só o run_id: a data do run (logical_date) não serve de "hoje" num
        # clear dias depois, nem num ambiente que agenda por intervalo.
        run_id, _ = datalakehouse.run_atual()
        return _coletar(_params(), run_id, datetime.now(timezone.utc))

    @task(
        execution_timeout=timedelta(hours=2),
        outlets=[
            _ASSET_STAGING,
            *(tabela(schemas.SCHEMA_SEEDS, t) for t in qd.tabelas_seeds()),
            tabela(schemas.SCHEMA_SEEDS, seeds_carga.tabela_controle(_FONTE)),
        ],
    )
    def carregar_seeds() -> dict[str, Any]:
        """Carrega em ``seeds`` as partições cujo staging ainda não foi carregado."""
        return _carregar(time.monotonic() + 60 * _MAX_RUN_MINUTES)

    @task
    def conferir(coleta: dict[str, Any], carga: dict[str, Any]) -> dict[str, Any]:
        """O veredito do run (ver ``_veredito``)."""
        _veredito(coleta, carga)
        return {"coleta": coleta, "carga": carga}

    resumo_coleta = coletar()
    resumo_carga = carregar_seeds()
    resumo_coleta >> resumo_carga
    conferir(resumo_coleta, resumo_carga) >> publicar_linhagem()


querido_diario_dag()

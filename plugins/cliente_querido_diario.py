"""Cliente da API do Querido Diário, para o Resultado 5 do Eixo 3.

O Resultado 5 do Eixo 3 (Patrimônio e Memória) procura nos diários oficiais
municipais os atos sobre patrimônio: tombamento, conselho e fundo municipal,
arquivo público, museu... A busca é a do Querido Diário (Open Knowledge
Brasil), pública e sem autenticação::

    GET https://api.queridodiario.org.br/gazettes
        ?querystring=<tema>&published_since=AAAA-MM-DD&published_until=AAAA-MM-DD
        &sort_by=ascending_date&size=100&offset=N
        &excerpt_size=500&number_of_excerpts=3&pre_tags=&post_tags=

Documentação em https://api.queridodiario.org.br/docs. O domínio antigo,
``api.queridodiario.ok.org.br``, não responde mais.

**Temas.** ``TEMAS`` e ``para_querystring`` são cópia do ``src/termos.py`` do
repositório ``cultura-em-numeros-eixo-3``, que fez a primeira coleta (e a deixou
incompleta, por volume e por limite da API). Mudar um termo aqui muda o que
conta como ato de patrimônio: combine com o Eixo 3 antes.

**Partição.** Um tema num mês (``Particao``). Cada uma é coletada inteira ou
não é: as páginas vão para o raw, a ``Coleta`` confere e só então o Parquet do
staging é gravado. A DAG retoma pelo staging.

**Limites da API, medidos em 01/12/2026.**

- ``total_gazettes`` satura em 10.000, e ``offset + size`` não passa disso (é a
  janela do Elasticsearch). "patrimônio cultural" e "arqueol*" já passam de 10
  mil no período inteiro; por mês, "patrimônio cultural" deu 181 em 03/2024.
  Uma janela com mais de ``MAX_POR_JANELA`` diários é dividida ao meio por data
  até caber, como fazia o extrator do eixo; offset fundo é lento e cai mais.
- ``size=1000`` volta 520 do Cloudflare depois de 30 segundos; ``size=200``
  volta em 16. ``POR_PAGINA`` fica em 100.
- A API cai e corta resposta: das primeiras sete consultas de teste, uma voltou
  sem corpo (nem JSON havia) e uma passou de 120 segundos. Daí o retry, que
  também cobre resposta 200 sem JSON, a pausa entre chamadas e o limite de
  chamadas por run na DAG.
- Zero diário é confirmado com uma segunda consulta antes de valer: num mês
  antigo, um zero falso fecharia o mês vazio sem alerta, porque a conferência
  passaria (0 = 0). Nunca vimos a API devolver zero falso; a consulta a mais
  custa uma chamada por janela vazia.
- Recusa com 403 o ``User-Agent`` padrão do Python: o cliente manda o próprio.

**Duplicata é do índice, não da paginação.** Um diário recoletado pelo Querido
Diário aparece duas vezes, com a mesma ``url`` e ``scraped_at`` diferente: 7
de 181 em 03/2024, recoletados em 12/2024, às vezes com trechos diferentes.
Os dois entram como vieram; deduplicar é da silver. A paginação por
``ascending_date`` é estável (a mesma busca, duas vezes, deu a mesma ordem), e
``Coleta`` confere que ``CHAVE_DO_DIARIO`` não se repete, que é o que uma
página deslocada produziria.

**Um PDF, vários municípios.** O diário de associação de municípios (``url``
em ``/2700000/``, em Alagoas, por exemplo) é um PDF só, e o Querido Diário o
devolve uma vez por município, com a mesma ``url`` e o mesmo ``scraped_at``
e ``territory_id``, ``txt_url`` e trechos próprios: em 04/2024, dois dos 220
de "patrimônio cultural". Por isso a chave de um diário inclui o município.
Deduplicar só pela ``url`` apaga municípios.

**Dado pessoal.** Os trechos (``excerpts``) são texto de diário oficial:
nomeação, contrato, tombamento de imóvel de particular. Trazem nome de pessoa
e, às vezes, CPF. É publicação oficial, mas não entra em log nem em PR
(``DADOS_SENSIVEIS``).
"""

from __future__ import annotations

import json
import logging
import re
import time
import unicodedata
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from functools import cached_property
from datetime import date, datetime, timedelta, timezone
from typing import Any

import httpx

import datalakehouse
import schemas_minc as schemas
import seeds_carga
from retry_helpers import retry_on_exception

URL_API = "https://api.queridodiario.org.br"
FONTE = schemas.FONTE_QUERIDO_DIARIO

POR_PAGINA = 100
# Janela do Elasticsearch: offset + size não passa disso, e total_gazettes
# satura nele (10.000 quer dizer "10.000 ou mais").
JANELA_MAXIMA = 10_000
# Acima disso a janela é dividida ao meio por data. É o MAX_POR_PARTE do eixo.
MAX_POR_JANELA = 1_000
EXCERPT_SIZE = 500
NUMBER_OF_EXCERPTS = 3
TIMEOUT_S = 120.0
TENTATIVAS = 4
FATOR_BACKOFF = 5.0
STATUS_TRANSITORIO = frozenset({429, 500, 502, 503, 504, 520, 522, 524})
PAUSA_ENTRE_CHAMADAS_S = 1.0
USER_AGENT = "minc-data-pipeline"

ANO_INICIAL = 2015
# Um mês está fechado quando foi coletado ao menos isto depois de acabar. O
# Querido Diário indexa diário atrasado e recoleta os antigos; antes disso, o
# mês volta a ser coletado a cada run.
#
# Limitação: o que o Querido Diário indexa depois que o mês fechou não entra.
# Quando ele passa a cobrir um município, indexa anos de diários para trás, e
# os meses antigos ficam subestimados. Uma vez por ano, rode a DAG com
# ``refazer`` (recorte por ``anos`` para caber em poucos runs).
REVISAO = timedelta(days=90)

# O run fica vermelho quando as falhas de rede passam disto. A API cai com
# frequência (em 07/12/2026, 8 de 12 partições num run voltaram 503 e 520), e
# um alerta que fica sempre vermelho deixa de ser lido. Mesma regra da
# senado_legislacao_dag. Conferência que não fecha (ColetaInconsistente) não
# entra aqui: ela deixa o run vermelho sempre, porque é o dado que está errado.
FALHAS_TOLERADAS = 10
FRACAO_DE_FALHAS_TOLERADA = 0.05

COLUNA_TEMA = "_tema"
COLUNA_MES = "_mes"
COLUNA_QUERYSTRING = "_querystring"
COLUNA_JANELA = "_janela"
COLUNA_PAGINA = "_pagina"
COLUNA_POSICAO = "_posicao"

# Os campos de cada diário, na ordem das colunas. ``edition`` falta em parte
# dos diários (a API omite a chave), e fica nulo.
CAMPOS: tuple[str, ...] = (
    "territory_id",
    "territory_name",
    "state_code",
    "date",
    "edition",
    "is_extra_edition",
    "url",
    "txt_url",
    "scraped_at",
    "excerpts",
)
COLUNAS: tuple[str, ...] = CAMPOS + (
    COLUNA_TEMA,
    COLUNA_MES,
    COLUNA_QUERYSTRING,
    COLUNA_JANELA,
    COLUNA_PAGINA,
    COLUNA_POSICAO,
)

# O que identifica um diário numa resposta: o recorte de um município num PDF,
# numa coleta do Querido Diário.
CHAVE_DO_DIARIO: tuple[str, ...] = ("territory_id", "url", "scraped_at")

DADOS_SENSIVEIS: dict[str, tuple[str, ...]] = {
    "nome e CPF de pessoas citadas nos atos": ("excerpts",),
}

# Cópia de TEMAS_RESULTADO_5 (cultura-em-numeros-eixo-3, src/termos.py).
TEMAS: dict[str, tuple[str, ...]] = {
    "patrimonio_cultural": ("patrimônio cultural",),
    "patrimonio_imaterial": ("patrimônio imaterial",),
    "patrimonio_historico": ("patrimônio histórico",),
    "tombamento": ("tomba*",),
    "registro_bem_imaterial": ("registro de bem", "livro de registro"),
    "conselho_patrimonio": (
        "conselho municipal de patrimônio",
        "conselho de patrimônio",
    ),
    "fundo_patrimonio": (
        "fundo municipal de patrimônio",
        "fundo de proteção do patrimônio",
    ),
    "arquivo_publico": ("arquivo público municipal", "arquivo histórico municipal"),
    "museu": ("museu municipal",),
    "acervo": ("acervo histórico", "acervo documental", "acervo museológico"),
    "memoria": ("memória local", "centro de memória", "lugar de memória"),
    "mestres_saberes": ("mestres da cultura", "tesouro vivo", "patrimônio vivo"),
    # arquel* e arquol* pegam erro de digitação e de OCR (arquelogico).
    "arqueologico": ("arqueol*", "arquel*", "arquol*"),
}

logger = logging.getLogger(__name__)
_LOG = "[cliente_querido_diario.py]"


def excedeu_falhas(tentadas: int, falhas: int) -> bool:
    """Se as falhas de rede de um run passaram do que ele tolera."""
    return falhas > max(FALHAS_TOLERADAS, FRACAO_DE_FALHAS_TOLERADA * tentadas)


def falha_de_rede(exc: BaseException) -> bool:
    """Se ``exc`` é a API fora ou instável, a única falha que o run tolera.

    Status transitório e resposta sem JSON (``ErroTransitorio``, já depois das
    novas tentativas) e erro de conexão ou de tempo. Todo o resto (400, 403,
    resposta em outro formato, conferência que não fecha, erro ao gravar no
    MinIO) se repete no run seguinte e precisa de alguém.
    """
    return isinstance(exc, (ErroTransitorio, httpx.TransportError))


def tabela_seeds(tema: str) -> str:
    """``querido_diario_<tema>``: uma tabela por tema em ``seeds``."""
    if tema not in TEMAS:
        raise ValueError(f"tema fora de TEMAS: {tema!r}")
    return str(seeds_carga.validar_identificador(f"{FONTE}_{tema}"))


def tabelas_seeds() -> list[str]:
    return [tabela_seeds(t) for t in TEMAS]


# ── querystring ──────────────────────────────────────────────────────────


def sem_acento(texto: str) -> str:
    return "".join(
        c for c in unicodedata.normalize("NFD", texto) if unicodedata.category(c) != "Mn"
    )


def normalizar(texto: str) -> str:
    """Minúsculas, sem acento e com espaços colapsados."""
    return re.sub(r"\s+", " ", sem_acento(texto or "").lower()).strip()


def para_querystring(termos: Iterable[str]) -> str:
    """A ``simple_query_string`` do Elasticsearch para um tema.

    Testado pelo Eixo 3 em 08/10/2026: frase entre aspas diferencia acento, então
    cada frase vai com e sem acento; prefixo com ``*`` precisa vir sem acento
    (``arqueól*`` não acha nada).

    >>> para_querystring(["patrimônio cultural", "arqueol*"])
    '"patrimônio cultural" | "patrimonio cultural" | arqueol*'
    """
    partes: list[str] = []
    for termo in termos:
        if termo.endswith("*"):
            partes.append(normalizar(termo))
        else:
            partes.extend(f'"{v}"' for v in dict.fromkeys((termo, sem_acento(termo))))
    return " | ".join(partes)


# ── partição ─────────────────────────────────────────────────────────────


@dataclass(frozen=True, order=True)
class Janela:
    """Intervalo de datas de publicação, com as duas pontas incluídas."""

    desde: date
    ate: date

    @property
    def dias(self) -> int:
        return (self.ate - self.desde).days + 1

    def metades(self) -> tuple[Janela, Janela]:
        meio = self.desde + timedelta(days=self.dias // 2 - 1)
        return Janela(self.desde, meio), Janela(meio + timedelta(days=1), self.ate)

    def __str__(self) -> str:
        return f"{self.desde.isoformat()}__{self.ate.isoformat()}"


@dataclass(frozen=True, order=True)
class Particao:
    """Um tema num mês: a unidade de coleta, de retomada e de carga."""

    ano: int
    mes: int
    tema: str

    @property
    def periodo(self) -> str:
        return f"{self.ano:04d}-{self.mes:02d}"

    @property
    def chave(self) -> str:
        """``<tema>/AAAA-MM``: como a partição aparece no log e nas falhas."""
        return f"{self.tema}/{self.periodo}"

    @property
    def querystring(self) -> str:
        return para_querystring(TEMAS[self.tema])

    @property
    def primeiro_dia(self) -> date:
        return date(self.ano, self.mes, 1)

    @property
    def ultimo_dia(self) -> date:
        proximo = date(self.ano + self.mes // 12, self.mes % 12 + 1, 1)
        return proximo - timedelta(days=1)

    def janela(self, hoje: date) -> Janela:
        """O mês inteiro, ou até hoje se for o mês corrente."""
        return Janela(self.primeiro_dia, min(self.ultimo_dia, hoje))

    def fechada(self, coletada_em: datetime) -> bool:
        fim = datetime.combine(self.ultimo_dia, datetime.min.time(), timezone.utc)
        return coletada_em >= fim + timedelta(days=1) + REVISAO


def meses(hoje: date, ano_inicial: int = ANO_INICIAL) -> list[tuple[int, int]]:
    """``(ano, mês)`` de janeiro de ``ano_inicial`` até o mês de ``hoje``."""
    return [
        (ano, mes)
        for ano in range(ano_inicial, hoje.year + 1)
        for mes in range(1, 13)
        if (ano, mes) <= (hoje.year, hoje.month)
    ]


def a_coletar(
    hoje: date,
    coletadas: Mapping[Particao, datetime],
    temas: Sequence[str] = (),
    anos: Sequence[int] = (),
    refazer: bool = False,
) -> list[Particao]:
    """As partições que o run deve coletar, na ordem em que deve coletá-las.

    ``coletadas`` é a última coleta concluída de cada partição (o staging).
    Partição fechada fica de fora, salvo com ``refazer``. Primeiro as abertas que
    já foram coletadas (os meses recentes, que mantêm a tabela em dia), depois
    as nunca coletadas, da mais antiga para a mais nova. ``temas`` e ``anos``
    restringem; vazios, valem todos.

    Com ``refazer``, as já coletadas vão da coleta mais antiga para a mais nova:
    um recorte que não cabe num run continua, no seguinte, pelo que ainda não
    foi refeito, em vez de recomeçar do mês mais novo.
    """
    desconhecidos = set(temas) - set(TEMAS)
    if desconhecidos:
        raise ValueError(f"tema(s) fora de TEMAS: {sorted(desconhecidos)}")
    escolhidos = [t for t in TEMAS if not temas or t in temas]
    abertas, novas = [], []
    for ano, mes in meses(hoje):
        if anos and ano not in anos:
            continue
        for tema in escolhidos:
            particao = Particao(ano, mes, tema)
            coletada_em = coletadas.get(particao)
            if coletada_em is None:
                novas.append(particao)
            elif refazer or not particao.fechada(coletada_em):
                abertas.append(particao)
    if refazer:
        return sorted(abertas, key=lambda p: (coletadas[p], p)) + novas
    return sorted(abertas, reverse=True) + novas


# ── keys no datalakehouse ────────────────────────────────────────────────
#
#   raw/querido_diario/<tema>/ano=AAAA/mes=MM/<run>/pagina_NNNN.json
#   raw/querido_diario/<tema>/ano=AAAA/mes=MM/<run>/coleta.json
#   staging/querido_diario/<tema>/ano=AAAA/mes=MM/<run>.parquet
#
# O tema é a entidade do datalakehouse. A pasta de um run no raw vale pelo
# coleta.json; o staging só existe para partição conferida.

_KEY_STAGING = re.compile(
    rf"^{datalakehouse.CAMADA_STAGING}/{FONTE}/(?P<tema>[a-z_]+)/"
    r"ano=(?P<ano>\d{4})/mes=(?P<mes>\d{2})/(?P<run>[^/]+)\.parquet$"
)


def _pasta(camada: str, particao: Particao) -> str:
    return (
        f"{datalakehouse.prefixo(camada, FONTE, particao.tema)}"
        f"ano={particao.ano:04d}/mes={particao.mes:02d}/"
    )


def prefixo_staging() -> str:
    return f"{datalakehouse.CAMADA_STAGING}/{FONTE}/"


def key_pagina(particao: Particao, run_id: str, numero: int) -> str:
    run = datalakehouse.sanitizar_run_id(run_id)
    return f"{_pasta(datalakehouse.CAMADA_RAW, particao)}{run}/pagina_{numero:04d}.json"


def key_coleta(particao: Particao, run_id: str) -> str:
    run = datalakehouse.sanitizar_run_id(run_id)
    return f"{_pasta(datalakehouse.CAMADA_RAW, particao)}{run}/coleta.json"


def key_staging(particao: Particao, run_id: str) -> str:
    run = datalakehouse.sanitizar_run_id(run_id)
    return f"{_pasta(datalakehouse.CAMADA_STAGING, particao)}{run}.parquet"


def key_coleta_do_staging(key: str) -> str:
    """O ``coleta.json`` do run que gravou o staging ``key``."""
    achado = _KEY_STAGING.match(key)
    if achado is None:
        raise ValueError(f"key de staging inesperada: {key!r}")
    return (
        f"{datalakehouse.CAMADA_RAW}/{FONTE}/{achado['tema']}/ano={achado['ano']}/"
        f"mes={achado['mes']}/{achado['run']}/coleta.json"
    )


@dataclass(frozen=True)
class Staging:
    """O Parquet mais recente de uma partição."""

    particao: Particao
    key: str
    gravado_em: datetime


def stagings(
    objetos: Iterable[Mapping[str, Any]],
) -> tuple[dict[Particao, Staging], set[str]]:
    """O staging mais recente de cada partição, pela listagem do bucket.

    Parquet grande vira partes (``datalakehouse.agrupar_partes``); um com parte
    faltando volta em ``problemas`` e não conta como coletado. Key fora do
    padrão, ou de tema que saiu de ``TEMAS``, é ignorada.
    """
    quando = {str(o["Key"]): o["LastModified"] for o in objetos}
    completos, problemas = datalakehouse.agrupar_partes(quando)
    saida: dict[Particao, Staging] = {}
    for key, partes in completos.items():
        achado = _KEY_STAGING.match(key)
        if achado is None or achado["tema"] not in TEMAS:
            continue
        particao = Particao(int(achado["ano"]), int(achado["mes"]), achado["tema"])
        atual = Staging(particao, key, max(quando[p] for p in partes))
        anterior = saida.get(particao)
        if anterior is None or (atual.gravado_em, atual.key) > (
            anterior.gravado_em,
            anterior.key,
        ):
            saida[particao] = atual
    return saida, problemas


# ── HTTP ─────────────────────────────────────────────────────────────────


class ErroTransitorio(Exception):
    """Resposta que vale tentar de novo: ``STATUS_TRANSITORIO``, ou 200 sem JSON."""


class ColetaInconsistente(Exception):
    """As páginas de uma partição não fecham com o total que a API declarou."""


@dataclass(frozen=True)
class Pagina:
    """Uma resposta de ``/gazettes``, com o corpo como veio."""

    janela: Janela
    offset: int
    url: str
    corpo: bytes

    @cached_property
    def _dados(self) -> dict[str, Any]:
        dados = json.loads(self.corpo)
        if not isinstance(dados, dict) or not isinstance(dados.get("gazettes"), list):
            raise ValueError(f"{self.url}: a resposta não tem a lista 'gazettes'")
        return dados

    @property
    def total(self) -> int:
        valor = self._dados.get("total_gazettes")
        if isinstance(valor, bool) or not isinstance(valor, int):
            raise ValueError(f"{self.url}: total_gazettes não é um inteiro")
        return valor

    def diarios(self) -> list[dict[str, Any]]:
        return list(self._dados["gazettes"])


class ClienteQueridoDiario:
    """GET em ``/gazettes``, com retry nos status transitórios e pausa entre
    chamadas.

    ``TENTATIVAS`` tentativas, esperando 5, 25 e 125 s entre elas, em
    ``STATUS_TRANSITORIO``, em resposta sem JSON (a API às vezes corta o corpo)
    e em erro de rede. Outro status de erro falha na primeira. ``chamadas``
    conta as requisições, para a DAG limitar o run.
    """

    def __init__(
        self,
        transporte: httpx.BaseTransport | None = None,
        pausa_s: float = PAUSA_ENTRE_CHAMADAS_S,
    ) -> None:
        self.pausa_s = pausa_s
        self.chamadas = 0
        self.client = httpx.Client(
            base_url=URL_API,
            timeout=TIMEOUT_S,
            follow_redirects=True,
            headers={"Accept": "application/json", "User-Agent": USER_AGENT},
            transport=transporte,
        )

    def __enter__(self) -> ClienteQueridoDiario:
        return self

    def __exit__(self, *_: object) -> None:
        self.client.close()

    @retry_on_exception(
        max_attempts=TENTATIVAS,
        initial_delay=FATOR_BACKOFF,
        backoff_factor=FATOR_BACKOFF,
        exceptions_to_retry=(ErroTransitorio, httpx.TransportError),
    )
    def _get(self, params: Mapping[str, Any]) -> httpx.Response:
        if self.chamadas:
            time.sleep(self.pausa_s)
        self.chamadas += 1
        resposta = self.client.get("/gazettes", params=dict(params))
        if resposta.status_code in STATUS_TRANSITORIO:
            raise ErroTransitorio(f"{resposta.status_code} em {resposta.request.url}")
        resposta.raise_for_status()
        try:
            json.loads(resposta.content)
        except ValueError:
            raise ErroTransitorio(
                f"resposta sem JSON ({len(resposta.content)} bytes) em "
                f"{resposta.request.url}"
            ) from None
        return resposta

    def pagina(self, querystring: str, janela: Janela, offset: int) -> Pagina:
        resposta = self._get(
            {
                "querystring": querystring,
                "published_since": janela.desde.isoformat(),
                "published_until": janela.ate.isoformat(),
                "sort_by": "ascending_date",
                "size": POR_PAGINA,
                "offset": offset,
                "excerpt_size": EXCERPT_SIZE,
                "number_of_excerpts": NUMBER_OF_EXCERPTS,
                "pre_tags": "",
                "post_tags": "",
            }
        )
        pagina = Pagina(janela, offset, str(resposta.request.url), resposta.content)
        pagina.total  # falha aqui se a resposta não tem a forma esperada
        return pagina


# ── coleta de uma partição ───────────────────────────────────────────────


@dataclass
class Coleta:
    """As páginas de uma partição e a conferência do que elas somam."""

    particao: Particao
    janelas: list[dict[str, Any]] = field(default_factory=list)
    paginas: list[dict[str, Any]] = field(default_factory=list)
    chaves: list[tuple[str, ...]] = field(default_factory=list)

    @property
    def total(self) -> int:
        return sum(int(j["total"]) for j in self.janelas)

    def registrar(
        self, pagina: Pagina, diarios: Sequence[Mapping[str, Any]], key: str
    ) -> None:
        self.paginas.append(
            {
                "janela": str(pagina.janela),
                "offset": pagina.offset,
                "url": pagina.url,
                "key": key,
                "total_gazettes": pagina.total,
                "diarios": len(diarios),
                "bytes": len(pagina.corpo),
            }
        )
        self.chaves.extend(
            tuple(str(d.get(campo)) for campo in CHAVE_DO_DIARIO) for d in diarios
        )

    def conferir(self) -> None:
        """Falha se o total mudou entre as páginas de uma janela, se as páginas
        não somam o total ou se um diário (``CHAVE_DO_DIARIO``) se repete."""
        erros = []
        for janela in self.janelas:
            vistos = {
                p["total_gazettes"]
                for p in self.paginas
                if p["janela"] == janela["janela"] and not p.get("reconsulta")
            }
            if vistos != {janela["total"]}:
                erros.append(
                    f"{janela['janela']}: o total mudou durante a paginação "
                    f"({sorted(vistos)})"
                )
        if len(self.chaves) != self.total:
            erros.append(
                f"{len(self.chaves)} diários nas páginas, {self.total} declarados"
            )
        repetidos = sum(n - 1 for n in Counter(self.chaves).values() if n > 1)
        if repetidos:
            erros.append(f"{repetidos} diário(s) repetido(s) entre páginas")
        if erros:
            raise ColetaInconsistente(f"{self.particao.chave}: " + "; ".join(erros))

    def resumo(self) -> dict[str, Any]:
        """O registro da coleta que vai para o raw, ao lado das páginas."""
        return {
            "url": f"{URL_API}/gazettes",
            "tema": self.particao.tema,
            "periodo": self.particao.periodo,
            "querystring": self.particao.querystring,
            "parametros": {
                "sort_by": "ascending_date",
                "size": POR_PAGINA,
                "excerpt_size": EXCERPT_SIZE,
                "number_of_excerpts": NUMBER_OF_EXCERPTS,
            },
            "total": self.total,
            "diarios": len(self.chaves),
            "janelas": self.janelas,
            "paginas": self.paginas,
        }


def coletar(
    cliente: ClienteQueridoDiario,
    particao: Particao,
    hoje: date,
    gravar_pagina: Callable[[Pagina, int], str],
) -> tuple[Coleta, list[dict[str, str | None]]]:
    """Coleta uma partição inteira e devolve a coleta conferida e as linhas.

    ``gravar_pagina(pagina, numero)`` grava a resposta no raw e devolve a key.
    Toda resposta é gravada, também a que só serviu para descobrir que a janela
    precisa ser dividida e o zero que foi confirmado de novo: o raw é o que a
    API respondeu.
    """
    coleta = Coleta(particao)
    linhas: list[dict[str, str | None]] = []
    querystring = particao.querystring
    pendentes = [particao.janela(hoje)]
    numero = 0
    while pendentes:
        janela = pendentes.pop(0)
        pagina = cliente.pagina(querystring, janela, 0)
        numero += 1
        key = gravar_pagina(pagina, numero)
        if pagina.total == 0:
            # Zero só vale confirmado: ver "Zero diário" na docstring do módulo.
            coleta.paginas.append(
                {
                    "janela": str(janela),
                    "offset": 0,
                    "url": pagina.url,
                    "key": key,
                    "total_gazettes": 0,
                    "reconsulta": True,
                }
            )
            pagina = cliente.pagina(querystring, janela, 0)
            numero += 1
            key = gravar_pagina(pagina, numero)
        total = pagina.total
        if total > MAX_POR_JANELA and janela.dias > 1:
            coleta.paginas.append(
                {
                    "janela": str(janela),
                    "offset": 0,
                    "url": pagina.url,
                    "key": key,
                    "total_gazettes": total,
                    "dividida": True,
                }
            )
            pendentes[:0] = janela.metades()
            continue
        if total >= JANELA_MAXIMA:
            raise ColetaInconsistente(
                f"{particao.chave}: {total} ou mais diários em {janela}, acima da "
                f"janela de {JANELA_MAXIMA} da API, e a janela é de um dia só"
            )
        coleta.janelas.append({"janela": str(janela), "total": total})
        offset = 0
        while True:
            diarios = pagina.diarios()
            coleta.registrar(pagina, diarios, key)
            linhas.extend(
                linha(d, particao, querystring, janela, numero, posicao)
                for posicao, d in enumerate(diarios, start=1)
            )
            offset += POR_PAGINA
            if not diarios or offset >= total:
                break
            pagina = cliente.pagina(querystring, janela, offset)
            numero += 1
            key = gravar_pagina(pagina, numero)
    coleta.conferir()
    return coleta, linhas


# ── linha ────────────────────────────────────────────────────────────────


# Campos fora de CAMPOS já avisados no log: um aviso por campo, não por diário.
_AVISADOS: set[str] = set()


def texto(valor: Any) -> str | None:
    """O valor como texto, sem mudar o que ele diz. Lista vira JSON."""
    if valor is None or valor == "":
        return None
    if isinstance(valor, bool):
        return "true" if valor else "false"
    if isinstance(valor, (list, dict)):
        return json.dumps(valor, ensure_ascii=False, separators=(",", ":"))
    return str(valor)


def linha(
    diario: Mapping[str, Any],
    particao: Particao,
    querystring: str,
    janela: Janela,
    pagina: int,
    posicao: int,
) -> dict[str, str | None]:
    """Um diário como linha de texto (ADR 0012), uma coluna por campo de ``CAMPOS``.

    Campo novo da API fica só no raw, com aviso no log: entra na tabela quando
    alguém o puser em ``CAMPOS``.
    """
    sobrando = set(diario) - set(CAMPOS) - _AVISADOS
    if sobrando:
        _AVISADOS.update(sobrando)
        logger.warning(
            "%s campo(s) fora de CAMPOS, só no raw: %s", _LOG, sorted(sobrando)
        )
    registro = {campo: texto(diario.get(campo)) for campo in CAMPOS}
    registro[COLUNA_TEMA] = particao.tema
    registro[COLUNA_MES] = particao.periodo
    registro[COLUNA_QUERYSTRING] = querystring
    registro[COLUNA_JANELA] = str(janela)
    registro[COLUNA_PAGINA] = str(pagina)
    registro[COLUNA_POSICAO] = str(posicao)
    return registro

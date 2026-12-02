"""Cliente da API do Mapa da Cultura, para os Pontos de Cultura da Rede Cultura Viva.

O Eixo 5 do Cultura em Números conta os Pontos de Cultura chancelados por
município (``05_processamento_pncv.R``), a partir de um CSV que já chega
agregado. No Mapa da Cultura (mapa.cultura.gov.br, plataforma Mapas Culturais)
a chancela é um selo, o de id 6, "Ponto de Cultura", e os pontos são os
agentes que o têm::

    GET /api/agent/find?@select=id&@seals=IN(6)&@count=1
    GET /api/agent/find?@select=<CAMPOS>&@seals=IN(6)
                       &@limit=1000&@page=P&@order=id ASC

Sem autenticação, a API só devolve o que o cadastro torna público.

Conferido em 30/11 e 01/12/2026: 17.593 e depois 17.608 agentes com o selo,
ids únicos, quase todos coletivos (18 individuais), em 19 páginas de mil e
cerca de 45 segundos. O Eixo 5 usou 17.032 pontos, e um caderno da Teia 2026
cita 16.057 no Mapa da Cultura em 04/05/2026.

**Por que não o CSV do dados.cultura.gov.br.** O conjunto "Pontos de Cultura -
Rede Cultura Viva" do portal tem um recurso marcado como ``api`` que é um CSV de
31/10/2025, com 7.257 pontos, sem a chancela e sem código IBGE.

**Por que não o banco do Mapas.** A ``mapas_ingestion_trino`` copia o banco
para ``mapas.bronze_*``, mas conferido em produção em 01/12/2026: o último run
era de 08/10/2026 (a DAG só roda quando disparada), e o banco não fecha o
buraco de município abaixo. A ``validate_date`` da ``seal_relation`` não serve
de critério de chancela: 17.526 dos 17.641 selos estavam com a data no passado.

**Cerca de um quarto sem município.** Uns 4,6 mil pontos não têm
``geoMunicipio_cod``; desses, uns 3,8 mil não têm município nem no endereço nem
coordenada. Quase todos foram certificados em 2025 e 2026 e entraram no
cadastro sem endereço. Não há onde buscar: no banco do Mapas, o campo de
endereço da sede do formulário de certificação está preenchido em só 713
inscrições desses pontos, e o agente do responsável (``parent``) tem município
em 942 casos. ``parent`` vem na carga para a silver usar o município do
responsável como aproximação, marcada como tal. O resto depende da SCDC.

**Selo sem data.** A API pública não mostra quando o selo foi dado nem a
validade (``sealRelations`` vem nulo).

**Campos.** ``CAMPOS`` é uma lista fechada, pedida em ``@select``. Ficam de
fora ``rcv_registration``, que custa cerca de 27 segundos a cada 100 agentes
(com ele uma página de mil estoura o timeout) e aponta para uma inscrição que a
API não devolve, e coordenada, e-mail e telefone, que não servem à contagem por
município e podem ser da casa de quem mantém o ponto. O nome de agente
``Individual`` é nome de pessoa (``DADOS_SENSIVEIS``).

**Ordem.** Por ``id``, a chave do agente: sem empate, a paginação por página não
repete nem pula agente enquanto o cadastro não muda. O cadastro é vivo, então
``Coleta`` confere o total antes e depois de paginar.

**Página incompleta.** Em 01/12/2026 três das 18 páginas vieram com 998, 999 e
997 agentes, e a soma bateu com o ``@count``. A API aplica o ``@limit`` sobre as
linhas da junção do agente com as relações de selo e só depois junta as
repetidas: um ponto com o selo 6 mais de uma vez ocupa mais de uma vaga da
página, e nenhum se perde. Conferido no banco do Mapas em 02/12/2026: entre os
agentes públicos ordenados por id, as linhas a mais caem 2 na página 1, 1 na 6
e 3 na 10 (um ponto com quatro relações), exatamente o que faltou. Por isso a
paginação para na primeira página vazia, não na primeira incompleta. Uma página
vazia no meio pararia a paginação cedo; aí os ids não fecham com o total e
``Coleta`` falha.

**Linha.** ``linha`` faz de cada agente uma linha de texto (ADR 0012), uma
coluna por campo de ``CAMPOS``, com o nome em snake_case. Campo que o agente
não traz fica nulo (a API omite a chave: ``geoEstado`` falta em parte dos
agentes). ``type`` e as datas vêm como objeto e vão como JSON, sem achatar:
achatar é da silver.

A API fica atrás do Cloudflare: o cliente manda um ``User-Agent`` próprio (a
API do Querido Diário recusou com 403 o padrão do Python em 30/11/2026).
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from functools import cached_property
from typing import Any

import httpx

import seeds_carga
from retry_helpers import retry_on_exception

URL_API = "https://mapa.cultura.gov.br/api"
SELO_PONTO_DE_CULTURA = 6
POR_PAGINA = 1_000
# Com os campos de CAMPOS, uma página de mil volta em menos de 1 segundo.
TIMEOUT_S = 120.0
TENTATIVAS = 5
FATOR_BACKOFF = 2.0
STATUS_TRANSITORIO = frozenset({429, 500, 502, 503, 504})
PAUSA_ENTRE_PAGINAS_S = 1.0
USER_AGENT = "minc-data-pipeline"
# Uns 17,6 mil em 01/12/2026. Bem menos que isso é a API respondendo errado
# (filtro de selo ignorado ou quebrado), e a carga completa trocaria a tabela
# por uma quase vazia.
MINIMO_DE_PONTOS = 10_000

CAMPOS: tuple[str, ...] = (
    "id",
    "name",
    "type",
    "status",
    "parent",
    "createTimestamp",
    "updateTimestamp",
    "geoMunicipio_cod",
    "geoMunicipio",
    "geoEstado",
    "En_Municipio",
    "En_Estado",
)
# O que a API acrescenta a todo item, fora do @select.
_CHAVES_DA_API = frozenset({"@entityType"})

# O selo da carga: é o período de seeds_carga.substituir_periodo, então cada
# run substitui todos os agentes do selo, e quem o perdeu sai da tabela.
COLUNA_SELO = "_selo"
COLUNA_PAGINA = "_pagina"
COLUNA_POSICAO = "_posicao"

ENTIDADE = "pontos_de_cultura"

# Colunas com dado pessoal, pelo nome da coluna. O nome do agente é o nome da
# pessoa quando o tipo é "Individual"; nos coletivos, é o nome do ponto.
DADOS_SENSIVEIS: dict[str, tuple[str, ...]] = {
    "nome de pessoa (agentes do tipo Individual)": ("name",),
}

logger = logging.getLogger(__name__)
_LOG = "[cliente_cultura_viva.py]"


def tabela_seeds() -> str:
    return f"cultura_viva_{ENTIDADE}"


def nome_de_coluna(campo: str) -> str:
    """``createTimestamp`` vira ``create_timestamp``; ``En_Estado``, ``en_estado``."""
    nome = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", campo).lower()
    nome = re.sub(r"_+", "_", nome)
    return str(seeds_carga.validar_identificador(nome))


COLUNAS: tuple[str, ...] = tuple(nome_de_coluna(c) for c in CAMPOS) + (
    COLUNA_SELO,
    COLUNA_PAGINA,
    COLUNA_POSICAO,
)


# ── HTTP ─────────────────────────────────────────────────────────────────


class ErroTransitorio(Exception):
    """Status que vale tentar de novo (``STATUS_TRANSITORIO``)."""


class ColetaInconsistente(Exception):
    """As páginas não fecham com o total que a API declarou."""


@dataclass(frozen=True)
class Pagina:
    """Uma resposta da API, com o corpo como veio."""

    numero: int
    url: str
    corpo: bytes

    @cached_property
    def _lidos(self) -> list[dict[str, Any]]:
        dados = json.loads(self.corpo)
        if not isinstance(dados, list):
            raise ValueError(f"{self.url}: a resposta não é uma lista")
        return dados

    def agentes(self) -> list[dict[str, Any]]:
        """Os agentes da página, lidos do corpo uma vez só."""
        return self._lidos


class ClienteCulturaViva:
    """GET na API do Mapa da Cultura, com retry nos status transitórios.

    ``TENTATIVAS`` tentativas, esperando 2, 4, 8 e 16 s entre elas, em
    ``STATUS_TRANSITORIO`` e em erro de rede. Outro status de erro falha na
    primeira.
    """

    def __init__(
        self,
        transporte: httpx.BaseTransport | None = None,
        pausa_s: float = PAUSA_ENTRE_PAGINAS_S,
    ) -> None:
        self.pausa_s = pausa_s
        self.client = httpx.Client(
            base_url=URL_API,
            timeout=TIMEOUT_S,
            follow_redirects=True,
            headers={"Accept": "application/json", "User-Agent": USER_AGENT},
            transport=transporte,
        )

    def __enter__(self) -> ClienteCulturaViva:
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
        resposta = self.client.get("/agent/find", params=dict(params))
        if resposta.status_code in STATUS_TRANSITORIO:
            raise ErroTransitorio(f"{resposta.status_code} em {resposta.request.url}")
        resposta.raise_for_status()
        return resposta

    def total(self) -> int:
        """Quantos agentes têm o selo, pelo ``@count`` da API."""
        resposta = self._get(
            {
                "@select": "id",
                "@seals": f"IN({SELO_PONTO_DE_CULTURA})",
                "@count": 1,
            }
        )
        valor: object = resposta.json()
        if isinstance(valor, bool) or not isinstance(valor, int):
            raise ValueError(f"{resposta.request.url}: @count não é um inteiro")
        return valor

    def pagina(self, numero: int) -> Pagina:
        resposta = self._get(
            {
                "@select": ",".join(CAMPOS),
                "@seals": f"IN({SELO_PONTO_DE_CULTURA})",
                "@limit": POR_PAGINA,
                "@page": numero,
                "@order": "id ASC",
            }
        )
        return Pagina(
            numero=numero, url=str(resposta.request.url), corpo=resposta.content
        )

    def paginas(self) -> Iterator[Pagina]:
        """As páginas a partir da 1, até a primeira que vier vazia.

        A página vazia também é devolvida: é ela que mostra que a paginação
        acabou, e fica no raw ao lado das outras.
        """
        numero = 1
        while True:
            pagina = self.pagina(numero)
            yield pagina
            if not pagina.agentes():
                return
            logger.info("%s página %d lida", _LOG, numero)
            numero += 1
            time.sleep(self.pausa_s)


# ── conferência ──────────────────────────────────────────────────────────


@dataclass
class Coleta:
    """As páginas de um run, e a conferência do que elas somam."""

    total_antes: int
    total_depois: int | None = None
    paginas: list[dict[str, Any]] = field(default_factory=list)
    ids: list[str] = field(default_factory=list)

    def registrar(
        self, pagina: Pagina, agentes: Sequence[Mapping[str, Any]], key: str
    ) -> None:
        self.paginas.append(
            {
                "pagina": pagina.numero,
                "url": pagina.url,
                "key": key,
                "agentes": len(agentes),
                "bytes": len(pagina.corpo),
            }
        )
        self.ids.extend(str(a.get("id")) for a in agentes)

    def conferir(self) -> None:
        """Falha se as páginas não somam o total, se o total mudou durante a
        paginação, se um id aparece duas vezes ou se vieram menos pontos que
        ``MINIMO_DE_PONTOS``."""
        erros = []
        if self.total_antes < MINIMO_DE_PONTOS:
            erros.append(
                f"{self.total_antes} pontos, esperava ao menos {MINIMO_DE_PONTOS}"
            )
        if self.total_depois is None:
            erros.append("o total depois da paginação não foi lido")
        elif self.total_depois != self.total_antes:
            erros.append(
                f"o total mudou durante a paginação: {self.total_antes} antes, "
                f"{self.total_depois} depois"
            )
        repetidos = sorted(i for i, n in Counter(self.ids).items() if n > 1)
        if repetidos:
            erros.append(f"{len(repetidos)} id(s) repetido(s), como {repetidos[:5]}")
        if len(set(self.ids)) != self.total_antes:
            erros.append(
                f"{len(set(self.ids))} ids únicos, {self.total_antes} declarados"
            )
        if erros:
            raise ColetaInconsistente("; ".join(erros))

    def resumo(self) -> dict[str, Any]:
        """O registro da coleta que vai para o raw, ao lado das páginas."""
        return {
            "url": f"{URL_API}/agent/find",
            "selo": SELO_PONTO_DE_CULTURA,
            "parametros": {
                "@select": ",".join(CAMPOS),
                "@limit": POR_PAGINA,
                "@order": "id ASC",
            },
            "total_antes": self.total_antes,
            "total_depois": self.total_depois,
            "agentes": len(self.ids),
            "paginas": self.paginas,
        }


# ── linha ────────────────────────────────────────────────────────────────


def texto(valor: Any) -> str | None:
    """O valor como texto, sem mudar o que ele diz. Objeto vira JSON compacto."""
    if valor is None or valor == "":
        return None
    if isinstance(valor, bool):
        return "true" if valor else "false"
    if isinstance(valor, (list, dict)):
        return json.dumps(valor, ensure_ascii=False, separators=(",", ":"))
    return str(valor)


def linha(agente: Mapping[str, Any], pagina: int, posicao: int) -> dict[str, str | None]:
    """Um agente como linha de texto, com uma coluna por campo de ``CAMPOS``.

    Falha se a API devolver um campo fora de ``CAMPOS``: aí o ``@select``
    deixou de valer, e o que entraria na tabela é desconhecido (pode ser dado
    pessoal).
    """
    if agente.get("id") in (None, ""):
        raise ValueError("um agente veio sem id, que é a chave da linha")
    sobrando = set(agente) - set(CAMPOS) - _CHAVES_DA_API
    if sobrando:
        raise ValueError(
            f"o agente {agente.get('id')} veio com campos fora do @select: "
            f"{sorted(sobrando)}"
        )
    registro = {nome_de_coluna(c): texto(agente.get(c)) for c in CAMPOS}
    registro[COLUNA_SELO] = str(SELO_PONTO_DE_CULTURA)
    registro[COLUNA_PAGINA] = str(pagina)
    registro[COLUNA_POSICAO] = str(posicao)
    return registro

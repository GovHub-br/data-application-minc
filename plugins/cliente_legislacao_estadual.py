"""Normas estaduais dos 14 estados que têm API pública (Eixo 3, issue #299).

Não existe uma API nacional de legislação estadual: cada estado tem a sua, ou
não tem. Em 14/12/2026 testamos os 27, e 14 respondem com as normas de 2022 em
diante, por oito sistemas::

    sapl  AL AM PB PI RO RR TO  /api/norma/normajuridica/       (Interlegis)
    mg    MG                    dados abertos da ALMG
    go    GO                    Casa Civil
    pa    PA                    Banco de Leis da Alepa
    pr    PR                    Assembleia do Paraná
    se    SE                    Legislação do governo de Sergipe
    es    ES                    Assembleia do Espírito Santo
    df    DF                    PLE da Câmara Legislativa

Sem API encontrada: RN, RJ, PE, RS, MA, MT, SC, AP, AC, CE, BA e MS. São Paulo
publica um ZIP que respondeu 503 no dia do teste. Estado ausente daqui é estado
sem dado, não estado sem norma. GO, SE e DF não documentam a API: é a que o
próprio site usa, e pode mudar sem aviso.

**O que entra.** A lista de normas de cada ano, de todos os assuntos, com os
campos de ``Sistema.campos``. A escolha das normas de cultura e patrimônio é
regra de negócio e fica para a gold. Cada ``coletar`` traz um estado e um ano.

**Os tipos variam.** As APIs do SAPL, do PR e do ES são das assembleias e quase
não trazem decreto do governador. GO, SE, PA, MG e DF trazem, e neles o decreto é
de um quinto a quatro quintos das normas. Comparar o total de dois estados sem
olhar o tipo compara coisas diferentes.

**Conferência.** As normas únicas coletadas têm de somar o total que a origem
declara; senão ``ColetaInconsistente``. Sergipe não declara total: a coleta vai
até a primeira página vazia, e só a repetição de id e o ano são conferidos. Toda
norma tem de ser do ano pedido, porque a API de Goiás ignora, sem erro, filtro
que não conhece. Ano já encerrado que volta sem norma nenhuma também falha.

**Pará.** A consulta devolve no máximo 50 normas, sem paginação e sem avisar
que cortou. ``_pa`` divide a busca por tipo e por trecho do número, até fechar
com o total que a página do Banco de Leis mostra. São cerca de 200 consultas por
ano, com pausa entre elas: a documentação pede para não repetir consulta em
intervalo curto, e a API responde sem JSON quando isso acontece.

**O que fica de fora** (``Sistema.campos_fora`` e ``ES_TIPOS_FORA``), também do
raw:

- ``texto`` e ``textoConsolidado`` de MG: o texto integral, uns 60 KB por norma;
- ``ip`` e ``user`` do SAPL: quem cadastrou a norma, e de onde;
- os Atos Administrativos do ES, que são atos de pessoal da Assembleia (nomeação,
  férias), com nome e matrícula de servidor. São mais da metade do que a API
  devolve e não são legislação.

As ementas ainda podem citar nomes de pessoas (título de cidadão, denominação de
rua): não vão para o log.

**Paraná.** Só responde em HTTP, sem TLS. Devolve uma linha por movimentação:
a lei sancionada com veto parcial derrubado vem duas vezes, como sancionada e
como promulgada (a 21.364, de 2023). As duas linhas ficam; a silver escolhe.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date
from typing import Any

import httpx

import seeds_carga
from retry_helpers import retry_on_exception

ANO_INICIAL = 2022
USER_AGENT = "minc-data-pipeline"
# MG devolve o texto integral junto, e cada página leva até uns 15 segundos.
TIMEOUT_S = 120.0
TENTATIVAS = 5
FATOR_BACKOFF = 2.0
STATUS_TRANSITORIO = frozenset({429, 500, 502, 503, 504})
PAUSA_S = 1.0
# Trava contra paginação que nunca esvazia. O maior ano tem uns 25 pedidos; o
# Pará, que divide a busca, umas centenas.
MAXIMO_DE_PEDIDOS = 2_000

PA_LIMITE = 50
# As opções do filtro "tipo" do Banco de Leis. Tipo novo aparece como diferença
# entre o total do ano e a soma dos tipos, e a coleta falha.
PA_TIPOS = (1, 2, 3, 4, 10, 11, 12)
ES_TIPOS_FORA = frozenset({"AtMe"})

COLUNA_UF = "_uf"
COLUNA_ANO = "_ano_consulta"
# O período de seeds_carga.substituir_periodo: cada carga troca um estado e um ano.
COLUNA_PERIODO = "_uf_ano"
COLUNA_TIPO_NOME = "_tipo_nome"

logger = logging.getLogger(__name__)
_LOG = "[cliente_legislacao_estadual.py]"


class ErroTransitorio(Exception):
    """Resposta que vale tentar de novo."""


class ColetaInconsistente(Exception):
    """O que veio não fecha com o que a origem declara."""


# ── HTTP ─────────────────────────────────────────────────────────────────


class ClienteHttp:
    """GET e POST com pausa entre pedidos e retry nos erros transitórios.

    Corpo que não é JSON conta como transitório: é como o Pará responde quando
    recebe pedidos demais. Redirecionamento não é seguido: se uma API mudar de
    endereço, a coleta falha com o 3xx em vez de ler outro host.
    """

    def __init__(
        self, transporte: httpx.BaseTransport | None = None, pausa_s: float = PAUSA_S
    ) -> None:
        self.pausa_s = pausa_s
        self.pedidos = 0
        self.client = httpx.Client(
            timeout=TIMEOUT_S,
            follow_redirects=False,
            headers={"User-Agent": USER_AGENT},
            transport=transporte,
        )

    def __enter__(self) -> ClienteHttp:
        return self

    def __exit__(self, *_: object) -> None:
        self.client.close()

    @retry_on_exception(
        max_attempts=TENTATIVAS,
        initial_delay=FATOR_BACKOFF,
        backoff_factor=FATOR_BACKOFF,
        exceptions_to_retry=(ErroTransitorio, httpx.TransportError),
    )
    def _pedir(
        self,
        url: str,
        params: Mapping[str, Any] | None,
        corpo: Mapping[str, Any] | None,
        como_json: bool,
    ) -> httpx.Response:
        if corpo is None:
            resposta = self.client.get(url, params=params)
        else:
            resposta = self.client.post(url, params=params, json=corpo)
        if resposta.status_code in STATUS_TRANSITORIO:
            raise ErroTransitorio(f"{resposta.status_code} em {resposta.request.url}")
        if resposta.status_code != 200:
            raise httpx.HTTPStatusError(
                f"{resposta.status_code} em {resposta.request.url}",
                request=resposta.request,
                response=resposta,
            )
        if como_json:
            try:
                resposta.json()
            except ValueError as erro:
                raise ErroTransitorio(
                    f"resposta que não é JSON em {resposta.request.url}"
                ) from erro
        return resposta

    def pedir(
        self,
        url: str,
        params: Mapping[str, Any] | None = None,
        corpo: Mapping[str, Any] | None = None,
        como_json: bool = True,
    ) -> httpx.Response:
        if self.pedidos >= MAXIMO_DE_PEDIDOS:
            raise ColetaInconsistente(f"mais de {MAXIMO_DE_PEDIDOS} pedidos em {url}")
        if self.pedidos:
            time.sleep(self.pausa_s)
        self.pedidos += 1
        return self._pedir(url, params, corpo, como_json)


# ── catálogo ─────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Pagina:
    """Uma resposta da API, com as normas que trouxe.

    ``total`` é o que a origem diz ter no ``grupo`` (o tipo, quando a consulta é
    dividida por tipo); ``None`` quando ela não diz.
    """

    url: str
    corpo: bytes
    itens: list[dict[str, Any]]
    total: int | None = None
    grupo: str = ""


Leitor = Callable[[ClienteHttp, str, int], Iterator[Pagina]]


@dataclass(frozen=True)
class Sistema:
    """Um sistema de origem: como ler, os campos que viram coluna e o ano da norma.

    ``chave`` identifica a linha e vem em todo item. Os outros campos podem faltar
    num item (MG omite o que está vazio) e aí ficam nulos.
    """

    nome: str
    ler: Leitor
    chave: tuple[str, ...]
    campos: tuple[str, ...]
    ano: Callable[[Mapping[str, Any]], str]
    campos_fora: frozenset[str] = frozenset()

    @property
    def tabela(self) -> str:
        return f"legislacao_estadual_{self.nome}"

    @property
    def colunas(self) -> tuple[str, ...]:
        return tuple(nome_de_coluna(c) for c in self.campos) + (
            COLUNA_TIPO_NOME,
            COLUNA_UF,
            COLUNA_ANO,
            COLUNA_PERIODO,
        )


@dataclass(frozen=True)
class Estado:
    uf: str
    sistema: str
    url: str


def nome_de_coluna(campo: str) -> str:
    """``dataPublicacao`` vira ``data_publicacao``; ``__str__``, ``str``."""
    nome = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", campo).lower()
    nome = re.sub(r"_+", "_", nome).strip("_")
    return str(seeds_carga.validar_identificador(nome))


def _ano_campo(item: Mapping[str, Any]) -> str:
    return str(item.get("ano"))


# ── leitores, um por sistema ─────────────────────────────────────────────


def _pagina(resposta: httpx.Response, itens: Any, total: Any, grupo: str = "") -> Pagina:
    if not isinstance(itens, list):
        raise ColetaInconsistente(f"{resposta.request.url}: sem a lista de normas")
    if total is not None and (isinstance(total, bool) or not isinstance(total, int)):
        raise ColetaInconsistente(f"{resposta.request.url}: o total não é um inteiro")
    return Pagina(str(resposta.request.url), resposta.content, itens, total, grupo)


def _paginar(
    pedir: Callable[[int], Pagina], primeira: int = 1, ate_vazia: bool = False
) -> Iterator[Pagina]:
    """Páginas em sequência até somar o total ou, com ``ate_vazia``, até a vazia."""
    lidos = 0
    numero = primeira
    while True:
        pagina = pedir(numero)
        yield pagina
        lidos += len(pagina.itens)
        if not pagina.itens or (not ate_vazia and lidos >= (pagina.total or 0)):
            return
        numero += 1


def _sapl(http: ClienteHttp, url: str, ano: int) -> Iterator[Pagina]:
    """SAPL. O tipo da norma vem como id, e cada estado tem a própria lista."""
    resposta = http.pedir(f"{url}/api/norma/tiponormajuridica/", {"page_size": 100})
    dados = resposta.json()
    if dados["pagination"]["total_entries"] != len(dados["results"]):
        raise ColetaInconsistente(f"{url}: a lista de tipos veio incompleta")
    tipos = {t["id"]: t["descricao"] for t in dados["results"]}

    def pedir(numero: int) -> Pagina:
        r = http.pedir(
            f"{url}/api/norma/normajuridica/",
            {"ano": ano, "page_size": 100, "page": numero, "o": "id"},
        )
        d = r.json()
        itens = [{**i, COLUNA_TIPO_NOME: tipos.get(i.get("tipo"))} for i in d["results"]]
        return _pagina(r, itens, d["pagination"]["total_entries"])

    yield from _paginar(pedir)


def _mg(http: ClienteHttp, url: str, ano: int) -> Iterator[Pagina]:
    def pedir(numero: int) -> Pagina:
        r = http.pedir(url, {"ano": ano, "formato": "json", "tp": 100, "p": numero})
        d = r.json()["resultado"]
        return _pagina(r, d.get("listaItem", []), d["noOcorrencias"])

    yield from _paginar(pedir)


def _go(http: ClienteHttp, url: str, ano: int) -> Iterator[Pagina]:
    def pedir(numero: int) -> Pagina:
        r = http.pedir(url, {"ano": ano, "page": numero, "qtd_por_pagina": 100})
        d = r.json()
        return _pagina(r, d["resultados"], d["total_resultados"])

    yield from _paginar(pedir)


def _se(http: ClienteHttp, url: str, ano: int) -> Iterator[Pagina]:
    """Sergipe limita a página a 50 e não declara o total."""

    def pedir(numero: int) -> Pagina:
        r = http.pedir(url, {"Page": numero, "Quantity": 50, "Year": ano})
        return _pagina(r, r.json()["data"], None)

    yield from _paginar(pedir, ate_vazia=True)


def _df(http: ClienteHttp, url: str, ano: int) -> Iterator[Pagina]:
    def pedir(numero: int) -> Pagina:
        r = http.pedir(
            url, {"page": numero, "size": 500, "sort": "id,asc"}, corpo={"ano": ano}
        )
        d = r.json()
        return _pagina(r, d["content"], d["totalElements"])

    yield from _paginar(pedir, primeira=0)


def _pr(http: ClienteHttp, url: str, ano: int) -> Iterator[Pagina]:
    """O Paraná devolve o ano inteiro de uma vez."""
    r = http.pedir(url, corpo={"ano": ano})
    d = r.json()
    if not d.get("sucesso"):
        raise ColetaInconsistente(f"{url}: a API respondeu sem sucesso")
    yield _pagina(r, d["lista"], d["totalRegistrosSemLimitador"])


def _es(http: ClienteHttp, url: str, ano: int) -> Iterator[Pagina]:
    """Espírito Santo, tipo a tipo, para não pedir os atos de pessoal."""
    tipos = http.pedir(f"{url}tipos/").json()["Data"]
    for tipo in tipos:
        if tipo["sigla"] in ES_TIPOS_FORA:
            continue

        def pedir(numero: int, tipo: Mapping[str, Any] = tipo) -> Pagina:
            r = http.pedir(
                url, {"ano": ano, "tipo": tipo["id"], "pag": numero, "qtd": 200}
            )
            d = r.json()
            return _pagina(r, d["Data"], d["total"], grupo=str(tipo["sigla"]))

        yield from _paginar(pedir)


def _pa_total(http: ClienteHttp, url: str, params: Mapping[str, Any]) -> int:
    """O total da página do Banco de Leis, que a API não informa."""
    r = http.pedir(f"{url}/index.php", params, como_json=False)
    achado = re.search(r"([\d.]+)\s*resultado\(s\)", re.sub(r"<[^>]+>", "", r.text))
    if achado is None:
        raise ColetaInconsistente(f"{r.request.url}: não achei o total de resultados")
    return int(achado[1].replace(".", ""))


def _pa(http: ClienteHttp, url: str, ano: int) -> Iterator[Pagina]:
    """Divide a busca até trazer tudo, porque cada consulta corta em 50.

    ``numero`` busca por trecho: ``239`` acha 2390 a 2399 e 2239. Os números de
    um ano são quase contínuos, então as dezenas abaixo do maior número trazem
    quase tudo; três seguidas sem novidade encerram a descida. O que sobra (uma
    lei de número antigo publicada no ano) sai alongando, um dígito por vez,
    todo trecho que ainda vem cortado.
    """
    total_ano = _pa_total(http, url, {"ano": ano})
    soma = 0
    for tipo in PA_TIPOS:
        base = {"ano": ano, "tipo": tipo}
        total = _pa_total(http, url, base)
        soma += total
        vistos: set[Any] = set()
        numeros: set[int] = set()
        feitos: dict[str, int] = {}

        def pedir(
            termo: str,
            base: Mapping[str, Any] = base,
            total: int = total,
            vistos: set[Any] = vistos,
            numeros: set[int] = numeros,
            feitos: dict[str, int] = feitos,
        ) -> tuple[Pagina, int]:
            params = {**base, "numero": termo} if termo else base
            r = http.pedir(f"{url}/api/leis.php", params)
            pagina = _pagina(r, r.json()["resultados"], total, grupo=str(base["tipo"]))
            novos = {i["id"] for i in pagina.itens} - vistos
            vistos.update(novos)
            numeros.update(
                int(i["numero"]) for i in pagina.itens if str(i["numero"]).isdigit()
            )
            feitos[termo] = len(pagina.itens)
            return pagina, len(novos)

        if not total:
            continue
        yield pedir("")[0]
        sem_novidade = 0
        dezena = max(numeros, default=-1) // 10
        while len(vistos) < total and dezena >= 0 and sem_novidade < 3:
            pagina, novos = pedir(str(dezena))
            yield pagina
            sem_novidade = 0 if novos else sem_novidade + 1
            dezena -= 1
        fila = [str(d) for d in range(10)]
        while len(vistos) < total and fila:
            termo = fila.pop(0)
            if termo not in feitos:
                yield pedir(termo)[0]
            if feitos[termo] >= PA_LIMITE:
                fila += [f"{termo}{d}" for d in range(10)]
    if soma != total_ano:
        raise ColetaInconsistente(
            f"PA {ano}: os tipos somam {soma} normas e o ano tem {total_ano}; há tipo "
            "fora de PA_TIPOS"
        )


_CAMPOS_SAPL = (
    "id",
    "__str__",
    "texto_integral",
    "numero",
    "ano",
    "esfera_federacao",
    "data",
    "data_publicacao",
    "veiculo_publicacao",
    "ementa",
    "indexacao",
    "observacao",
    "complemento",
    "data_vigencia",
    "data_ultima_atualizacao",
    "tipo",
    "materia",
    "orgao",
    "assuntos",
    "autores",
)

SISTEMAS: dict[str, Sistema] = {
    s.nome: s
    for s in (
        Sistema(
            "sapl",
            _sapl,
            ("id",),
            _CAMPOS_SAPL,
            _ano_campo,
            campos_fora=frozenset({"ip", "user"}),
        ),
        Sistema(
            "mg",
            _mg,
            # numDoc se repete entre normas diferentes.
            ("norma",),
            (
                "numDoc",
                "norma",
                "tipo",
                "numero",
                "ano",
                "data",
                "origem",
                "fonte",
                "ementa",
                "indexacao",
                "resumo",
                "observacao",
                "situacao",
                "vigencia",
                "relevancia",
                "atualizacao",
            ),
            _ano_campo,
            campos_fora=frozenset({"texto", "textoConsolidado"}),
        ),
        Sistema(
            "go",
            _go,
            ("id",),
            (
                "id",
                "ano",
                "numero",
                "ementa",
                "data_legislacao",
                "link_externo",
                "tipo_legislacao",
                "diarios",
                "estado_legislacao",
            ),
            _ano_campo,
        ),
        Sistema(
            "pa",
            _pa,
            ("id",),
            ("id", "numero", "ano", "tipo", "ementa", "arquivo", "link_pdf"),
            _ano_campo,
        ),
        Sistema(
            "pr",
            _pr,
            ("codigo", "tipoMovimentacao", "numeroDiarioOficialMovimentacao"),
            (
                "codigo",
                "data",
                "palavraChave",
                "ementa",
                "resumo",
                "assunto",
                "autores",
                "numero",
                "ano",
                "dataPublicacao",
                "numeroDiarioOficial",
                "codigoTipoNormaLegal",
                "descricaoTipoNormaLegal",
                "numeroDiarioOficialMovimentacao",
                "tipoMovimentacao",
                "conclusaoMovimentacao",
                "dataPublicacaoDiarioOficialMovimentacao",
                "veiculoPublicacao",
            ),
            _ano_campo,
        ),
        Sistema(
            "se",
            _se,
            ("id",),
            (
                "id",
                "isConsolidated",
                "summary",
                "number",
                "tags",
                "actType",
                "publicationDate",
                "createdAt",
                "actDate",
            ),
            lambda item: str(item.get("actDate"))[:4],
        ),
        Sistema(
            "es",
            _es,
            ("id",),
            (
                "id",
                "sigla",
                "tipo",
                "tipoId",
                "origem",
                "numero",
                "ano",
                "data",
                "situacao",
                "arquivoHtml",
                "arquivo",
                "ementa",
            ),
            _ano_campo,
        ),
        Sistema(
            "df",
            _df,
            ("id",),
            (
                "id",
                "tipoNorma",
                "autores",
                "ementa",
                "ano",
                "dataAssinatura",
                "siglaNumeroAno",
            ),
            _ano_campo,
        ),
    )
}

ESTADOS: dict[str, Estado] = {
    e.uf: e
    for e in (
        Estado("AL", "sapl", "https://sapl.al.al.leg.br"),
        Estado("AM", "sapl", "https://sapl.al.am.leg.br"),
        Estado("PB", "sapl", "https://sapl3.al.pb.leg.br"),
        Estado("PI", "sapl", "https://sapl.al.pi.leg.br"),
        Estado("RO", "sapl", "https://sapl.al.ro.leg.br"),
        Estado("RR", "sapl", "https://sapl.al.rr.leg.br"),
        Estado("TO", "sapl", "https://sapl.al.to.leg.br"),
        Estado(
            "MG",
            "mg",
            "https://dadosabertos.almg.gov.br/api/v2/legislacao/mineira/pesquisa/"
            "direcionada",
        ),
        Estado(
            "GO", "go", "https://legisla.casacivil.go.gov.br/api/v2/pesquisa/legislacoes"
        ),
        Estado("PA", "pa", "https://bancodeleis.alepa.pa.gov.br"),
        Estado(
            "PR",
            "pr",
            "http://webservices.assembleia.pr.leg.br/api/public/norma-legal/filtrar",
        ),
        Estado("SE", "se", "https://api.legislacao.se.gov.br/api/v1/public/acts"),
        Estado("ES", "es", "https://www3.al.es.gov.br/api/publico/legislacao/"),
        Estado("DF", "df", "https://ple.cl.df.gov.br/pleservico/api/public/norma/buscar"),
    )
}


def anos_padrao(hoje: date) -> list[int]:
    return list(range(ANO_INICIAL, hoje.year + 1))


# ── coleta ───────────────────────────────────────────────────────────────


def texto(valor: Any) -> str | None:
    """O valor como texto, sem mudar o que ele diz. Objeto vira JSON compacto."""
    if valor is None or valor == "":
        return None
    if isinstance(valor, bool):
        return "true" if valor else "false"
    if isinstance(valor, (list, dict)):
        return json.dumps(valor, ensure_ascii=False, separators=(",", ":"))
    return str(valor)


def corpo_para_raw(pagina: Pagina, fora: frozenset[str]) -> bytes:
    """O corpo como veio ou, se traz campo que não guardamos, sem esse campo."""
    if not any(fora & item.keys() for item in pagina.itens):
        return pagina.corpo

    def sem_fora(valor: Any) -> Any:
        if isinstance(valor, dict):
            return {k: sem_fora(v) for k, v in valor.items() if k not in fora}
        if isinstance(valor, list):
            return [sem_fora(v) for v in valor]
        return valor

    return json.dumps(sem_fora(json.loads(pagina.corpo)), ensure_ascii=False).encode()


@dataclass
class Coleta:
    """As normas de um estado e um ano, e a conferência do que somam."""

    uf: str
    ano: int
    paginas: list[dict[str, Any]] = field(default_factory=list)
    totais: dict[str, int | None] = field(default_factory=dict)
    _por_chave: dict[tuple[str | None, ...], dict[str, str | None]] = field(
        default_factory=dict
    )

    @property
    def estado(self) -> Estado:
        return ESTADOS[self.uf]

    @property
    def sistema(self) -> Sistema:
        return SISTEMAS[self.estado.sistema]

    @property
    def periodo(self) -> str:
        return f"{self.uf}_{self.ano}"

    @property
    def total(self) -> int:
        """O total da origem; onde ela não declara, o que foi coletado."""
        declarados = [t for t in self.totais.values() if t is not None]
        return sum(declarados) if declarados else len(self._por_chave)

    def linha(self, item: Mapping[str, Any]) -> dict[str, str | None]:
        faltam = [c for c in self.sistema.chave if c not in item]
        if faltam:
            raise ColetaInconsistente(f"{self.periodo}: norma sem {faltam}, da chave")
        ano = self.sistema.ano(item)
        if ano != str(self.ano):
            raise ColetaInconsistente(
                f"{self.periodo}: veio norma de {ano}; o filtro de ano não valeu"
            )
        linha = {nome_de_coluna(c): texto(item.get(c)) for c in self.sistema.campos}
        linha[COLUNA_TIPO_NOME] = texto(item.get(COLUNA_TIPO_NOME))
        linha[COLUNA_UF] = self.uf
        linha[COLUNA_ANO] = str(self.ano)
        linha[COLUNA_PERIODO] = self.periodo
        return linha

    def registrar(self, pagina: Pagina, key: str) -> None:
        anterior = self.totais.setdefault(pagina.grupo, pagina.total)
        if anterior != pagina.total:
            raise ColetaInconsistente(
                f"{self.periodo}: o total mudou durante a coleta, de {anterior} para "
                f"{pagina.total}"
            )
        for item in pagina.itens:
            linha = self.linha(item)
            chave = tuple(linha[nome_de_coluna(c)] for c in self.sistema.chave)
            if chave[0] is None:
                raise ColetaInconsistente(f"{self.periodo}: norma sem id")
            if self._por_chave.setdefault(chave, linha) != linha:
                raise ColetaInconsistente(
                    f"{self.periodo}: a norma {chave} veio duas vezes, diferente"
                )
        self.paginas.append({"url": pagina.url, "key": key, "normas": len(pagina.itens)})

    def linhas(self) -> list[dict[str, str | None]]:
        return list(self._por_chave.values())

    def conferir(self, ano_corrente: int) -> None:
        if len(self._por_chave) != self.total:
            raise ColetaInconsistente(
                f"{self.periodo}: {len(self._por_chave)} normas coletadas, {self.total} "
                "declaradas"
            )
        if not self._por_chave and self.ano < ano_corrente:
            raise ColetaInconsistente(f"{self.periodo}: nenhuma norma num ano encerrado")
        sem_valor = [
            c
            for c in self.sistema.campos
            if all(linha[nome_de_coluna(c)] is None for linha in self.linhas())
        ]
        if sem_valor:
            logger.warning(
                "%s %s: campos sem nenhum valor: %s", _LOG, self.periodo, sem_valor
            )

    def resumo(self) -> dict[str, Any]:
        """O registro da coleta, que vai para o raw ao lado das páginas."""
        return {
            "uf": self.uf,
            "ano": self.ano,
            "sistema": self.sistema.nome,
            "url": self.estado.url,
            "normas": len(self._por_chave),
            "total_declarado": None if None in self.totais.values() else self.total,
            "totais_por_grupo": self.totais,
            "campos_fora": sorted(self.sistema.campos_fora),
            "paginas": self.paginas,
        }


def coletar(
    http: ClienteHttp,
    uf: str,
    ano: int,
    gravar: Callable[[int, bytes], str],
    ano_corrente: int,
) -> Coleta:
    """Lê as normas de ``uf`` em ``ano``, grava cada página e confere.

    ``gravar(numero, corpo)`` devolve a key onde a página ficou.
    """
    coleta = Coleta(uf, ano)
    sistema = coleta.sistema
    http.pedidos = 0
    paginas = sistema.ler(http, coleta.estado.url, ano)
    for numero, pagina in enumerate(paginas, start=1):
        corpo = corpo_para_raw(pagina, sistema.campos_fora)
        coleta.registrar(pagina, gravar(numero, corpo))
    coleta.conferir(ano_corrente)
    logger.info("%s %s: %d normas", _LOG, coleta.periodo, len(coleta.linhas()))
    return coleta

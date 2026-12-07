"""Cliente do Mapa da Cultura (Pontos de Cultura): paginação, total, retry,
conferência e linha.

O que importa aqui: a paginação para na primeira página vazia (não na
incompleta), a coleta falha quando o total muda, um id volta com outro conteúdo
ou vem pouco ponto (em vez de trocar a tabela por uma errada), a repetição
idêntica entre páginas fica uma vez só, e campo fora do ``@select`` não entra
na linha nem chega ao raw.

Com ``CULTURA_VIVA_REDE=1`` o último teste consulta a API de verdade. Sem a
variável, é pulado.
"""

import json
import os
from typing import Any

import httpx
import pytest

import cliente_cultura_viva as cv
import retry_helpers


@pytest.fixture
def sem_espera(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    esperas: list[float] = []
    monkeypatch.setattr(retry_helpers.time, "sleep", esperas.append)
    return esperas


def _agente(i: int, **extra: Any) -> dict[str, Any]:
    return {
        "id": i,
        "name": f"Ponto {i}",
        "type": {"id": 2, "name": "Coletivo"},
        "status": 1,
        "parent": 1000 + i,
        "createTimestamp": {"date": "2025-03-01 10:00:00.000000", "timezone": "x"},
        "geoMunicipio_cod": "5300108",
        "En_Estado": "DF",
        "@entityType": "agent",
        **extra,
    }


def _api(agentes: list[dict[str, Any]], pedidos: list[httpx.Request]) -> Any:
    def responder(request: httpx.Request) -> httpx.Response:
        pedidos.append(request)
        if request.url.params.get("@count"):
            return httpx.Response(200, json=len(agentes))
        limite = int(request.url.params["@limit"])
        pagina = int(request.url.params["@page"])
        return httpx.Response(200, json=agentes[(pagina - 1) * limite : pagina * limite])

    return httpx.MockTransport(responder)


def test_pagina_ate_a_primeira_vazia_com_o_select_e_a_ordem(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cv, "POR_PAGINA", 2)
    pedidos: list[httpx.Request] = []
    agentes = [_agente(i) for i in range(1, 6)]
    with cv.ClienteCulturaViva(_api(agentes, pedidos), pausa_s=0) as cliente:
        assert cliente.total() == 5
        paginas = list(cliente.paginas())
    assert [len(p.agentes()) for p in paginas] == [2, 2, 1, 0]
    params = pedidos[1].url.params
    assert params["@seals"] == "IN(6)"
    assert params["@order"] == "id ASC"
    assert params["@select"] == ",".join(cv.CAMPOS)
    assert "rcv_registration" not in params["@select"]
    assert pedidos[1].headers["User-Agent"] == cv.USER_AGENT


def test_total_que_nao_e_inteiro_falha() -> None:
    transporte = httpx.MockTransport(lambda r: httpx.Response(200, json=[{"id": 1}]))
    with cv.ClienteCulturaViva(transporte) as cliente:
        with pytest.raises(ValueError, match="@count"):
            cliente.total()


def test_retry_em_503_e_desiste_em_404(sem_espera: list[float]) -> None:
    respostas = [httpx.Response(503), httpx.Response(200, json=17_000)]
    transporte = httpx.MockTransport(lambda r: respostas.pop(0))
    with cv.ClienteCulturaViva(transporte) as cliente:
        assert cliente.total() == 17_000
    assert sem_espera == [cv.FATOR_BACKOFF]

    pedidos: list[httpx.Request] = []

    def nao_achou(request: httpx.Request) -> httpx.Response:
        pedidos.append(request)
        return httpx.Response(404)

    with cv.ClienteCulturaViva(httpx.MockTransport(nao_achou)) as cliente:
        with pytest.raises(httpx.HTTPStatusError):
            cliente.total()
    assert len(pedidos) == 1


def _registrar(coleta: cv.Coleta, numero: int, agentes: list[dict[str, Any]]) -> None:
    pagina = cv.Pagina(numero=numero, url="https://x", corpo=json.dumps(agentes).encode())
    linhas = [cv.linha(a, numero, i) for i, a in enumerate(pagina.agentes(), start=1)]
    coleta.registrar(pagina, linhas, f"raw/pagina_{numero:04d}.json")


def _coleta(ids: list[int], antes: int, depois: int | None) -> cv.Coleta:
    coleta = cv.Coleta(total_antes=antes, total_depois=depois)
    _registrar(coleta, 1, [{"id": i} for i in ids])
    return coleta


def test_coleta_que_fecha_passa(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cv, "MINIMO_DE_PONTOS", 3)
    coleta = _coleta([1, 2, 3], 3, 3)
    coleta.conferir()
    resumo = coleta.resumo()
    assert resumo["selo"] == 6
    assert resumo["agentes"] == 3
    assert resumo["paginas"][0]["key"] == "raw/pagina_0001.json"


@pytest.mark.parametrize(
    ("ids", "antes", "depois", "erro"),
    [
        ([1, 2, 3], 3, 4, "o total mudou"),
        # Repetição idêntica fica uma vez só, e aí faltam ids para o total.
        ([1, 2, 2], 3, 3, "2 ids únicos, 3 declarados"),
        ([1, 2], 3, 3, "2 ids únicos, 3 declarados"),
        ([1, 2, 3], 3, None, "depois da paginação não foi lido"),
        ([1], 1, 1, "esperava ao menos 3"),
    ],
)
def test_coleta_inconsistente_falha(
    monkeypatch: pytest.MonkeyPatch,
    ids: list[int],
    antes: int,
    depois: int | None,
    erro: str,
) -> None:
    monkeypatch.setattr(cv, "MINIMO_DE_PONTOS", 3)
    with pytest.raises(cv.ColetaInconsistente, match=erro):
        _coleta(ids, antes, depois).conferir()


def test_ponto_repetido_identico_entre_paginas_fica_uma_vez(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cv, "MINIMO_DE_PONTOS", 3)
    coleta = cv.Coleta(total_antes=3, total_depois=3)
    _registrar(coleta, 1, [_agente(1), _agente(2)])
    _registrar(coleta, 2, [_agente(2), _agente(3)])
    coleta.conferir()
    assert [r["id"] for r in coleta.linhas()] == ["1", "2", "3"]
    # Fica a primeira ocorrência, com a página e a posição de onde veio.
    assert coleta.linhas()[1]["_pagina"] == "1"
    assert coleta.repetidos_identicos == ["2"]
    assert coleta.resumo()["repetidos_identicos"] == 1
    assert [p["agentes"] for p in coleta.resumo()["paginas"]] == [2, 2]


def test_ponto_repetido_com_conteudo_diferente_falha(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cv, "MINIMO_DE_PONTOS", 2)
    coleta = cv.Coleta(total_antes=2, total_depois=2)
    _registrar(coleta, 1, [_agente(1), _agente(2)])
    _registrar(coleta, 2, [_agente(2, geoMunicipio_cod="3550308")])
    with pytest.raises(cv.ColetaInconsistente, match="conteúdo diferente"):
        coleta.conferir()


def _api_em_paginas(
    paginas: list[list[dict[str, Any]]], totais: list[int]
) -> httpx.MockTransport:
    """Responde cada página como dada, e o @count na ordem de ``totais``."""

    def responder(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("@count"):
            return httpx.Response(200, json=totais.pop(0))
        numero = int(request.url.params["@page"])
        return httpx.Response(
            200, json=paginas[numero - 1] if numero <= len(paginas) else []
        )

    return httpx.MockTransport(responder)


def test_coletar_segue_depois_de_pagina_incompleta(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A decisão central do cliente: para na página vazia, não na incompleta.
    monkeypatch.setattr(cv, "POR_PAGINA", 2)
    monkeypatch.setattr(cv, "MINIMO_DE_PONTOS", 5)
    paginas = [[_agente(1), _agente(2)], [_agente(3)], [_agente(4), _agente(5)], []]
    gravadas: list[int] = []

    def gravar(pagina: cv.Pagina) -> str:
        gravadas.append(pagina.numero)
        return f"raw/pagina_{pagina.numero:04d}.json"

    transporte = _api_em_paginas(paginas, [5, 5])
    with cv.ClienteCulturaViva(transporte, pausa_s=0) as cliente:
        coleta = cv.coletar(cliente, gravar)
    assert gravadas == [1, 2, 3, 4]
    assert [p["agentes"] for p in coleta.paginas] == [2, 1, 2, 0]
    assert [r["id"] for r in coleta.linhas()] == ["1", "2", "3", "4", "5"]


def test_coletar_nao_grava_pagina_com_campo_fora_do_select(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cv, "POR_PAGINA", 2)
    paginas = [[_agente(1), _agente(2)], [_agente(3, email="x"), _agente(4)], []]
    gravadas: list[int] = []

    def gravar(pagina: cv.Pagina) -> str:
        gravadas.append(pagina.numero)
        return "raw/x.json"

    transporte = _api_em_paginas(paginas, [4, 4])
    with cv.ClienteCulturaViva(transporte, pausa_s=0) as cliente:
        with pytest.raises(ValueError, match="fora do @select"):
            cv.coletar(cliente, gravar)
    # A página 1 é válida e vai; a 2, com o e-mail, não chega ao raw.
    assert gravadas == [1]


def test_coletar_falha_quando_o_total_muda(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cv, "MINIMO_DE_PONTOS", 2)
    transporte = _api_em_paginas([[_agente(1), _agente(2)], []], [2, 3])
    with cv.ClienteCulturaViva(transporte, pausa_s=0) as cliente:
        with pytest.raises(cv.ColetaInconsistente, match="o total mudou"):
            cv.coletar(cliente, lambda p: "raw/x.json")


def test_redirecionamento_nao_e_seguido() -> None:
    def responder(request: httpx.Request) -> httpx.Response:
        if request.url.host == "outro.example":
            return httpx.Response(200, json=17_000)
        return httpx.Response(301, headers={"Location": "https://outro.example/api"})

    with cv.ClienteCulturaViva(httpx.MockTransport(responder)) as cliente:
        with pytest.raises(httpx.HTTPStatusError):
            cliente.total()


def test_linha_uma_coluna_por_campo_com_objeto_como_json() -> None:
    registro = cv.linha(_agente(7), pagina=2, posicao=5)
    assert list(registro) == list(cv.COLUNAS)
    assert registro["id"] == "7"
    assert registro["parent"] == "1007"
    assert registro["type"] == '{"id":2,"name":"Coletivo"}'
    assert json.loads(registro["create_timestamp"] or "")["date"].startswith("2025-03")
    assert registro["geo_municipio_cod"] == "5300108"
    assert registro["en_estado"] == "DF"
    # A API omite o campo que o agente não tem: fica nulo.
    assert registro["geo_estado"] is None
    assert registro["en_municipio"] is None
    assert (registro["_selo"], registro["_pagina"], registro["_posicao"]) == (
        "6",
        "2",
        "5",
    )


def test_campo_fora_do_select_falha_em_vez_de_entrar() -> None:
    with pytest.raises(ValueError, match="fora do @select"):
        cv.linha(_agente(1, cpf="000"), pagina=1, posicao=1)


@pytest.mark.parametrize("valor", [None, ""])
def test_agente_sem_id_falha(valor: Any) -> None:
    with pytest.raises(ValueError, match="sem id"):
        cv.linha(_agente(1, id=valor), pagina=1, posicao=1)


def test_pagina_le_o_corpo_uma_vez_so(monkeypatch: pytest.MonkeyPatch) -> None:
    leituras: list[bytes] = []
    loads_real = cv.json.loads

    def contar(corpo: Any, *a: Any, **k: Any) -> Any:
        leituras.append(corpo)
        return loads_real(corpo, *a, **k)

    monkeypatch.setattr(cv.json, "loads", contar)
    pagina = cv.Pagina(numero=1, url="https://x", corpo=b'[{"id": 1}]')
    assert pagina.agentes() == pagina.agentes() == [{"id": 1}]
    assert len(leituras) == 1


def test_nomes_de_coluna_em_snake_case() -> None:
    assert cv.nome_de_coluna("createTimestamp") == "create_timestamp"
    assert cv.nome_de_coluna("geoMunicipio_cod") == "geo_municipio_cod"
    assert cv.nome_de_coluna("En_Municipio") == "en_municipio"
    assert cv.tabela_seeds() == "cultura_viva_pontos_de_cultura"


def test_dados_sensiveis_sao_colunas_da_tabela() -> None:
    colunas = {c for grupo in cv.DADOS_SENSIVEIS.values() for c in grupo}
    assert colunas <= set(cv.COLUNAS)


@pytest.mark.skipif(not os.environ.get("CULTURA_VIVA_REDE"), reason="sem rede")
def test_api_publicada_tem_a_forma_conhecida() -> None:
    with cv.ClienteCulturaViva() as cliente:
        total = cliente.total()
        pagina = cliente.pagina(1)
    assert total >= cv.MINIMO_DE_PONTOS
    agentes = pagina.agentes()
    # A página pode vir incompleta (ver o módulo); a conta não mostra nomes.
    quantos = len(agentes)
    assert 0 < quantos <= cv.POR_PAGINA
    registros = [cv.linha(a, 1, i) for i, a in enumerate(agentes, start=1)]
    assert all(r["id"] for r in registros)
    assert sum(1 for r in registros if r["geo_municipio_cod"]) > len(registros) / 2

"""Cliente do Mapa da Cultura (Pontos de Cultura): paginação, total, retry,
conferência e linha.

O que importa aqui: a paginação para na primeira página vazia, a coleta falha
quando o total muda, um id se repete ou vem pouco ponto (em vez de trocar a
tabela por uma errada), e a linha não deixa entrar campo fora do ``@select``.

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


def _coleta(ids: list[int], antes: int, depois: int | None) -> cv.Coleta:
    coleta = cv.Coleta(total_antes=antes, total_depois=depois)
    corpo = json.dumps([{"id": i} for i in ids]).encode()
    pagina = cv.Pagina(numero=1, url="https://x", corpo=corpo)
    coleta.registrar(pagina, pagina.agentes(), "raw/pagina_0001.json")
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
        ([1, 2, 2], 3, 3, "repetido"),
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

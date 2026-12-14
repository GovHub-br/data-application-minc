"""Cliente da legislação estadual: os oito leitores, a conferência e a linha.

O que importa aqui: a coleta fecha com o total da origem ou falha; norma de outro
ano falha, porque há API que ignora o filtro sem avisar; o Pará, que corta em 50
sem dizer, é dividido até fechar; e o que não guardamos (texto integral, IP de
quem cadastrou, ato de pessoal do ES) não chega nem ao raw.

Com ``LEGISLACAO_REDE=1`` o último teste consulta as APIs de verdade.
"""

import json
import os
from collections.abc import Callable
from datetime import date
from typing import Any

import httpx
import pytest

import cliente_legislacao_estadual as le
import retry_helpers

_ANO = 2023


@pytest.fixture(autouse=True)
def esperas(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    feitas: list[float] = []
    monkeypatch.setattr(retry_helpers.time, "sleep", feitas.append)
    return feitas


def _norma(uf: str, i: int, **extra: Any) -> dict[str, Any]:
    """Uma norma com todos os campos do sistema, só com a chave e o ano valendo."""
    sistema = le.SISTEMAS[le.ESTADOS[uf].sistema]
    item: dict[str, Any] = dict.fromkeys(sistema.campos)
    item.update({sistema.chave[0]: i, "numero": str(i)})
    if uf == "SE":
        item["actDate"] = f"{_ANO}-01-07T00:00:00"
    else:
        item["ano"] = _ANO
    return {**item, **extra}


def _coletar(
    uf: str,
    responder: Callable[[httpx.Request], httpx.Response],
    ano_corrente: int = 2026,
) -> tuple[le.Coleta, dict[int, bytes]]:
    raw: dict[int, bytes] = {}

    def gravar(numero: int, corpo: bytes) -> str:
        raw[numero] = corpo
        return f"pagina_{numero}"

    with le.ClienteHttp(httpx.MockTransport(responder), pausa_s=0) as http:
        return le.coletar(http, uf, _ANO, gravar, ano_corrente), raw


def _fatia(itens: list[Any], numero: int, tamanho: int) -> list[Any]:
    return itens[(numero - 1) * tamanho : numero * tamanho]


def _sapl(itens: list[dict[str, Any]], total: int | None = None) -> Any:
    def responder(r: httpx.Request) -> httpx.Response:
        if "tiponorma" in r.url.path:
            tipos = [{"id": 1, "descricao": "Lei Ordinária"}]
            return httpx.Response(
                200, json={"pagination": {"total_entries": 1}, "results": tipos}
            )
        assert r.url.params["ano"] == str(_ANO)
        pagina = _fatia(itens, int(r.url.params["page"]), 100)
        n = len(itens) if total is None else total
        return httpx.Response(
            200, json={"pagination": {"total_entries": n}, "results": pagina}
        )

    return responder


def test_sapl_pagina_traduz_o_tipo_e_tira_ip_e_usuario_do_raw() -> None:
    itens = [_norma("AL", i, tipo=1, ip="10.0.0.1", user=7) for i in range(1, 251)]
    coleta, raw = _coletar("AL", _sapl(itens))
    assert coleta.total == len(coleta.linhas()) == 250
    assert len(raw) == 3
    assert b"10.0.0.1" not in raw[1] and b'"user"' not in raw[1]
    linha = coleta.linhas()[0]
    assert linha["_tipo_nome"] == "Lei Ordinária"
    assert linha["_uf_ano"] == "AL_2023"
    assert set(linha) == set(le.SISTEMAS["sapl"].colunas)


def test_raw_sem_campo_fora_e_o_corpo_como_veio() -> None:
    def responder(r: httpx.Request) -> httpx.Response:
        corpo = {
            "sucesso": True,
            "lista": [_norma("PR", 1)],
            "totalRegistrosSemLimitador": 1,
        }
        return httpx.Response(200, content=json.dumps(corpo, indent=3))

    _, raw = _coletar("PR", responder)
    assert raw[1].startswith(b'{\n   "sucesso"')


def test_menos_normas_que_o_total_falha() -> None:
    with pytest.raises(le.ColetaInconsistente, match="2 normas coletadas, 3"):
        _coletar("AL", _sapl([_norma("AL", 1), _norma("AL", 2)], total=3))


def test_filtro_de_ano_ignorado_falha() -> None:
    with pytest.raises(le.ColetaInconsistente, match="norma de 2011"):
        _coletar("AL", _sapl([_norma("AL", 1, ano=2011)]))


def test_zero_norma_so_vale_no_ano_corrente() -> None:
    with pytest.raises(le.ColetaInconsistente, match="ano encerrado"):
        _coletar("AL", _sapl([]))
    assert _coletar("AL", _sapl([]), ano_corrente=_ANO)[0].linhas() == []


def test_total_que_muda_no_meio_falha() -> None:
    itens = [_norma("GO", i) for i in range(1, 201)]
    totais = [200, 201]

    def responder(r: httpx.Request) -> httpx.Response:
        pagina = _fatia(itens, int(r.url.params["page"]), 100)
        return httpx.Response(
            200, json={"total_resultados": totais.pop(0), "resultados": pagina}
        )

    with pytest.raises(le.ColetaInconsistente, match="o total mudou"):
        _coletar("GO", responder)


def test_mesma_chave_com_conteudo_diferente_falha() -> None:
    itens = [_norma("AL", 1), _norma("AL", 1, ementa="outra")]
    with pytest.raises(le.ColetaInconsistente, match="duas vezes"):
        _coletar("AL", _sapl(itens))


def test_minas_usa_o_nome_da_norma_e_aceita_campo_omitido() -> None:
    # numDoc se repete entre normas diferentes, e a API omite o campo vazio.
    itens = [
        {"norma": f"Lei {i} 2023", "numDoc": "1", "ano": "2023", "texto": "<html>"}
        for i in (1, 2)
    ]

    def responder(r: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"resultado": {"noOcorrencias": 2, "listaItem": itens}}
        )

    coleta, raw = _coletar("MG", responder)
    assert [x["norma"] for x in coleta.linhas()] == ["Lei 1 2023", "Lei 2 2023"]
    assert coleta.linhas()[0]["resumo"] is None
    assert b"<html>" not in raw[1]


def test_parana_guarda_as_duas_movimentacoes_da_mesma_lei() -> None:
    itens = [
        _norma("PR", 9, tipoMovimentacao=m, numeroDiarioOficialMovimentacao=d)
        for m, d in (("SANCIONADO(A)", 1), ("PROMULGADO(A)", 2))
    ]

    def responder(r: httpx.Request) -> httpx.Response:
        assert json.loads(r.content) == {"ano": _ANO}
        return httpx.Response(
            200,
            json={"sucesso": True, "lista": itens, "totalRegistrosSemLimitador": 2},
        )

    assert len(_coletar("PR", responder)[0].linhas()) == 2


def test_sergipe_vai_ate_a_pagina_vazia() -> None:
    itens = [_norma("SE", i) for i in range(1, 101)]

    def responder(r: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"data": _fatia(itens, int(r.url.params["Page"]), 50)}
        )

    coleta, raw = _coletar("SE", responder)
    assert coleta.total == 100 and len(raw) == 3
    assert coleta.resumo()["total_declarado"] is None


def test_distrito_federal_comeca_na_pagina_zero() -> None:
    itens = [_norma("DF", i) for i in range(1, 502)]

    def responder(r: httpx.Request) -> httpx.Response:
        pagina = _fatia(itens, int(r.url.params["page"]) + 1, 500)
        return httpx.Response(200, json={"content": pagina, "totalElements": 501})

    assert len(_coletar("DF", responder)[0].linhas()) == 501


def test_espirito_santo_nao_pede_os_atos_de_pessoal() -> None:
    pedidos: list[str] = []

    def responder(r: httpx.Request) -> httpx.Response:
        if r.url.path.endswith("/tipos/"):
            tipos = [{"id": 3, "sigla": "LEI"}, {"id": 10, "sigla": "AtMe"}]
            return httpx.Response(200, json={"Data": tipos})
        pedidos.append(r.url.params["tipo"])
        return httpx.Response(200, json={"total": 1, "Data": [_norma("ES", 1)]})

    assert _coletar("ES", responder)[0].total == 1
    assert pedidos == ["3"]


def _para(normas: dict[int, list[int]], total_ano: int | None = None) -> Any:
    """O Banco de Leis: busca por trecho, do maior para o menor, corta em 50."""

    def responder(r: httpx.Request) -> httpx.Response:
        tipo = r.url.params.get("tipo")
        if r.url.path.endswith("index.php"):
            n = len(normas.get(int(tipo), [])) if tipo else total_ano
            if n is None:
                n = sum(map(len, normas.values()))
            return httpx.Response(
                200, text=f"<b>{n:,}</b> resultado(s)".replace(",", ".")
            )
        termo = r.url.params.get("numero", "")
        achados = [n for n in sorted(normas[int(tipo or 0)], reverse=True)]
        achados = [n for n in achados if termo in str(n)][:50]
        itens = [_norma("PA", int(f"{tipo}{n:06d}"), numero=str(n)) for n in achados]
        return httpx.Response(200, json={"resultados": itens, "total": len(itens)})

    return responder


def test_para_divide_a_busca_ate_fechar_com_o_site() -> None:
    # Uma lei de número antigo, longe das outras, só sai alongando o trecho.
    leis = [*range(9500, 9782), 7578]
    coleta, _ = _coletar("PA", _para({2: list(range(2108, 2855)), 3: leis, 10: [1, 2]}))
    assert len(coleta.linhas()) == 747 + 283 + 2
    assert coleta.totais == {"2": 747, "3": 283, "10": 2}


def test_para_com_tipo_desconhecido_falha() -> None:
    with pytest.raises(le.ColetaInconsistente, match="PA_TIPOS"):
        _coletar("PA", _para({3: [1, 2]}, total_ano=5))


def test_resposta_que_nao_e_json_e_tentada_de_novo(esperas: list[float]) -> None:
    respostas = [
        httpx.Response(200, text="muitas consultas"),
        httpx.Response(503),
        httpx.Response(200, json={"ok": 1}),
    ]
    transporte = httpx.MockTransport(lambda r: respostas.pop(0))
    with le.ClienteHttp(transporte, pausa_s=0) as http:
        assert http.pedir("https://x.test/a").json() == {"ok": 1}
    assert esperas == [2.0, 4.0]


def test_redirecionamento_falha_sem_seguir() -> None:
    transporte = httpx.MockTransport(
        lambda r: httpx.Response(301, headers={"location": "https://outro.test/"})
    )
    with le.ClienteHttp(transporte, pausa_s=0) as http:
        with pytest.raises(httpx.HTTPStatusError, match="301"):
            http.pedir("https://x.test/a")


def test_catalogo_tem_os_14_estados_e_colunas_validas() -> None:
    assert len(le.ESTADOS) == 14
    assert {e.sistema for e in le.ESTADOS.values()} == set(le.SISTEMAS)
    for sistema in le.SISTEMAS.values():
        assert len(set(sistema.colunas)) == len(sistema.colunas)
        assert set(sistema.chave) <= set(sistema.campos)
        assert not sistema.campos_fora & set(sistema.campos)
    assert le.nome_de_coluna("__str__") == "str"
    assert le.anos_padrao(date(2024, 5, 1)) == [2022, 2023, 2024]


@pytest.mark.skipif(
    os.environ.get("LEGISLACAO_REDE") != "1", reason="LEGISLACAO_REDE=1 consulta as APIs"
)
@pytest.mark.parametrize("uf", sorted(set(le.ESTADOS) - {"PA"}))
def test_apis_de_verdade(uf: str) -> None:
    with le.ClienteHttp() as http:
        assert le.coletar(http, uf, _ANO, lambda n, c: "", 2026).linhas()

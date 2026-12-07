"""Cliente do Querido Diário: temas, partição, retomada, paginação e conferência.

O que importa aqui: cada partição é coletada inteira ou falha (a conferência
pega página deslocada e total que muda), mês acima de ``MAX_POR_JANELA`` é
dividido até caber, a duplicata do índice entra como veio, e a retomada pula
mês fechado e refaz mês aberto.

Com ``QUERIDO_DIARIO_REDE=1`` o último teste consulta a API de verdade. Sem a
variável, é pulado.
"""

import json
import os
from datetime import date, datetime, timedelta, timezone
from typing import Any

import httpx
import pytest

import cliente_querido_diario as qd
import retry_helpers

_HOJE = date(2026, 12, 1)


@pytest.fixture
def sem_espera(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    esperas: list[float] = []
    monkeypatch.setattr(retry_helpers.time, "sleep", esperas.append)
    monkeypatch.setattr(qd.time, "sleep", esperas.append)
    return esperas


def _diario(dia: date, i: int, **extra: Any) -> dict[str, Any]:
    return {
        "territory_id": "3550308",
        "territory_name": "São Paulo",
        "state_code": "SP",
        "date": dia.isoformat(),
        "edition": str(i),
        "is_extra_edition": False,
        "url": f"https://exemplo/{dia.isoformat()}/{i}.pdf",
        "txt_url": f"https://exemplo/{dia.isoformat()}/{i}.txt",
        "scraped_at": "2026-01-01T00:00:00",
        "excerpts": ["tombamento do imóvel", "patrimônio"],
        **extra,
    }


def _api(
    diarios: list[dict[str, Any]],
    pedidos: list[httpx.Request],
    total: Any = None,
) -> httpx.MockTransport:
    """A busca filtrando ``diarios`` por data e paginando por offset."""

    def responder(request: httpx.Request) -> httpx.Response:
        pedidos.append(request)
        p = request.url.params
        desde, ate = p["published_since"], p["published_until"]
        achados = [d for d in diarios if desde <= d["date"] <= ate]
        offset, size = int(p["offset"]), int(p["size"])
        declarado = len(achados) if total is None else total(request, len(achados))
        return httpx.Response(
            200,
            json={
                "total_gazettes": min(declarado, qd.JANELA_MAXIMA),
                "gazettes": achados[offset : offset + size],
            },
        )

    return httpx.MockTransport(responder)


def _gravador(gravadas: dict[str, bytes]) -> Any:
    def gravar(pagina: qd.Pagina, numero: int) -> str:
        key = f"pagina_{numero:04d}"
        gravadas[key] = pagina.corpo
        return key

    return gravar


# ── temas e querystring ──────────────────────────────────────────────────


def test_querystring_poe_frase_com_e_sem_acento_e_prefixo_sem_acento() -> None:
    assert qd.para_querystring(["patrimônio cultural", "arqueol*"]) == (
        '"patrimônio cultural" | "patrimonio cultural" | arqueol*'
    )
    assert qd.para_querystring(["museu municipal"]) == '"museu municipal"'


def test_tolerancia_a_falha_de_rede_e_dez_ou_cinco_por_cento() -> None:
    assert not qd.excedeu_falhas(12, 10)
    assert qd.excedeu_falhas(12, 11)
    assert not qd.excedeu_falhas(1_000, 50)
    assert qd.excedeu_falhas(1_000, 51)


def test_os_treze_temas_do_resultado_5_uma_tabela_cada() -> None:
    assert len(qd.TEMAS) == 13
    assert qd.tabela_seeds("museu") == "querido_diario_museu"
    assert len(set(qd.tabelas_seeds())) == 13
    with pytest.raises(ValueError):
        qd.tabela_seeds("inexistente")
    assert all(qd.para_querystring(t) for t in qd.TEMAS.values())


# ── partição e retomada ──────────────────────────────────────────────────


def test_particao_janela_do_mes_e_do_mes_corrente() -> None:
    assert qd.Particao(2024, 2, "museu").janela(_HOJE) == qd.Janela(
        date(2024, 2, 1), date(2024, 2, 29)
    )
    assert qd.Particao(2026, 12, "museu").janela(_HOJE) == qd.Janela(_HOJE, _HOJE)
    assert qd.Particao(2024, 12, "museu").ultimo_dia == date(2024, 12, 31)
    assert qd.Particao(2024, 3, "museu").chave == "museu/2024-03"


def test_metades_cobrem_a_janela_sem_sobrepor() -> None:
    janela = qd.Janela(date(2024, 3, 1), date(2024, 3, 31))
    a, b = janela.metades()
    assert (a.desde, b.ate) == (janela.desde, janela.ate)
    assert b.desde == a.ate + timedelta(days=1)
    assert a.dias + b.dias == 31
    dois = qd.Janela(date(2024, 3, 1), date(2024, 3, 2)).metades()
    assert [j.dias for j in dois] == [1, 1]


def test_mes_fecha_noventa_dias_depois_do_fim() -> None:
    particao = qd.Particao(2024, 3, "museu")
    fim = datetime(2024, 4, 1, tzinfo=timezone.utc)
    assert not particao.fechada(fim + timedelta(days=89))
    assert particao.fechada(fim + qd.REVISAO)


def test_a_coletar_refaz_abertas_primeiro_e_pula_fechadas() -> None:
    longe = datetime(2026, 11, 30, tzinfo=timezone.utc)
    recente = qd.Particao(2026, 11, "museu")
    fechada = qd.Particao(2020, 5, "museu")
    coletadas = {recente: longe, fechada: longe}
    pendentes = qd.a_coletar(_HOJE, coletadas, temas=["museu"])
    assert pendentes[0] == recente
    assert fechada not in pendentes
    assert pendentes[1] == qd.Particao(2015, 1, "museu")
    # Da 2015-01 à 2026-12 são 144 meses; uma fechada fica de fora.
    assert len(pendentes) == 143


def test_a_coletar_filtra_e_refaz_e_recusa_tema_desconhecido() -> None:
    longe = datetime(2026, 11, 30, tzinfo=timezone.utc)
    fechada = qd.Particao(2020, 5, "museu")
    pendentes = qd.a_coletar(
        _HOJE, {fechada: longe}, temas=["museu"], anos=[2020], refazer=True
    )
    assert len(pendentes) == 12 and pendentes[0] == fechada
    with pytest.raises(ValueError, match="tema"):
        qd.a_coletar(_HOJE, {}, temas=["inexistente"])


def test_keys_e_leitura_do_staging() -> None:
    p = qd.Particao(2024, 3, "museu")
    run = "manual__2026-12-01T12:00:00+00:00"
    staging = qd.key_staging(p, run)
    assert staging.startswith("staging/querido_diario/museu/ano=2024/mes=03/")
    assert qd.key_coleta_do_staging(staging) == qd.key_coleta(p, run)
    assert qd.key_pagina(p, run, 3).endswith("/pagina_0003.json")

    cedo = datetime(2026, 1, 1, tzinfo=timezone.utc)
    tarde = cedo + timedelta(days=1)
    velho = qd.key_staging(p, "run_velho")
    novo = qd.key_staging(p, "run_novo")
    lista, problemas = qd.stagings(
        [
            {"Key": velho, "LastModified": cedo},
            {"Key": novo, "LastModified": tarde},
            {
                "Key": "staging/querido_diario/sumiu/ano=2024/mes=03/r.parquet",
                "LastModified": tarde,
            },
            {"Key": "staging/querido_diario/lixo.txt", "LastModified": tarde},
        ]
    )
    assert not problemas
    assert lista == {p: qd.Staging(p, novo, tarde)}


# ── coleta ───────────────────────────────────────────────────────────────


def test_coleta_pagina_o_mes_e_guarda_cada_resposta(
    monkeypatch: pytest.MonkeyPatch, sem_espera: list[float]
) -> None:
    monkeypatch.setattr(qd, "POR_PAGINA", 2)
    dia = date(2024, 3, 5)
    # A duplicata do índice: mesma url, outro scraped_at. Entra como veio.
    diarios = [_diario(dia, i) for i in range(5)] + [
        _diario(dia, 0, scraped_at="2026-06-01T00:00:00")
    ]
    pedidos: list[httpx.Request] = []
    gravadas: dict[str, bytes] = {}
    with qd.ClienteQueridoDiario(_api(diarios, pedidos)) as cliente:
        coleta, linhas = qd.coletar(
            cliente, qd.Particao(2024, 3, "tombamento"), _HOJE, _gravador(gravadas)
        )

    assert len(linhas) == coleta.total == 6
    assert len(gravadas) == 3 and cliente.chamadas == 3
    params = pedidos[0].url.params
    assert params["querystring"] == "tomba*"
    assert params["sort_by"] == "ascending_date"
    assert (params["published_since"], params["published_until"]) == (
        "2024-03-01",
        "2024-03-31",
    )
    assert pedidos[0].headers["User-Agent"] == qd.USER_AGENT
    assert (linhas[0]["_tema"], linhas[0]["_mes"]) == ("tombamento", "2024-03")
    assert linhas[0]["excerpts"] == '["tombamento do imóvel","patrimônio"]'
    assert linhas[0]["is_extra_edition"] == "false"
    assert set(linhas[0]) == set(qd.COLUNAS)
    assert json.loads(json.dumps(coleta.resumo()))["total"] == 6
    # Pausa entre chamadas, não antes da primeira.
    assert sem_espera == [qd.PAUSA_ENTRE_CHAMADAS_S] * 2


def test_mes_grande_e_dividido_ate_caber(
    monkeypatch: pytest.MonkeyPatch, sem_espera: list[float]
) -> None:
    monkeypatch.setattr(qd, "MAX_POR_JANELA", 3)
    monkeypatch.setattr(qd, "POR_PAGINA", 10)
    diarios = [_diario(date(2024, 3, d), i) for d in (2, 10, 20, 28) for i in range(2)]
    pedidos: list[httpx.Request] = []
    with qd.ClienteQueridoDiario(_api(diarios, pedidos)) as cliente:
        coleta, linhas = qd.coletar(
            cliente, qd.Particao(2024, 3, "museu"), _HOJE, _gravador({})
        )
    assert len(linhas) == coleta.total == 8
    janelas = [j["janela"] for j in coleta.janelas]
    assert janelas == sorted(janelas)
    assert all(j["total"] <= 3 for j in coleta.janelas)
    # Toda resposta fica no raw, também a que só mostrou que era preciso dividir.
    assert len(coleta.paginas) == len(pedidos)


def test_dia_acima_da_janela_da_api_falha(sem_espera: list[float]) -> None:
    pedidos: list[httpx.Request] = []
    api = _api([], pedidos, total=lambda _r, _n: qd.JANELA_MAXIMA)
    with (
        qd.ClienteQueridoDiario(api) as cliente,
        pytest.raises(qd.ColetaInconsistente, match="janela"),
    ):
        qd.coletar(cliente, qd.Particao(2026, 12, "museu"), _HOJE, _gravador({}))


def test_conferencia_pega_pagina_deslocada(
    monkeypatch: pytest.MonkeyPatch, sem_espera: list[float]
) -> None:
    monkeypatch.setattr(qd, "POR_PAGINA", 2)
    diarios = [_diario(date(2024, 3, 5), i) for i in range(4)]

    def responder(request: httpx.Request) -> httpx.Response:
        # A segunda página repete o fim da primeira: um diário some, outro dobra.
        offset = int(request.url.params["offset"])
        inicio = 1 if offset else 0
        return httpx.Response(
            200, json={"total_gazettes": 4, "gazettes": diarios[inicio : inicio + 2]}
        )

    with (
        qd.ClienteQueridoDiario(httpx.MockTransport(responder)) as cliente,
        pytest.raises(qd.ColetaInconsistente, match="repetido"),
    ):
        qd.coletar(cliente, qd.Particao(2024, 3, "museu"), _HOJE, _gravador({}))


def test_mesmo_pdf_em_dois_municipios_nao_e_repeticao(
    sem_espera: list[float],
) -> None:
    # Diário de associação de municípios: um PDF, uma linha por município, com a
    # mesma url e o mesmo scraped_at (patrimônio cultural, 04/2024, Alagoas).
    dia = date(2024, 4, 15)
    diarios = [
        _diario(dia, 1, territory_id=t, txt_url=f"https://exemplo/{t}.txt")
        for t in ("2702504", "2704708")
    ]
    with qd.ClienteQueridoDiario(_api(diarios, [])) as cliente:
        coleta, linhas = qd.coletar(
            cliente, qd.Particao(2024, 4, "patrimonio_cultural"), _HOJE, _gravador({})
        )
    assert coleta.total == len(linhas) == 2
    assert {linha["territory_id"] for linha in linhas} == {"2702504", "2704708"}


def test_conferencia_pega_total_que_muda(
    monkeypatch: pytest.MonkeyPatch, sem_espera: list[float]
) -> None:
    monkeypatch.setattr(qd, "POR_PAGINA", 2)
    diarios = [_diario(date(2024, 3, 5), i) for i in range(4)]
    api = _api(
        diarios, [], total=lambda r, n: n + (1 if int(r.url.params["offset"]) else 0)
    )
    with (
        qd.ClienteQueridoDiario(api) as cliente,
        pytest.raises(qd.ColetaInconsistente, match="total mudou"),
    ):
        qd.coletar(cliente, qd.Particao(2024, 3, "museu"), _HOJE, _gravador({}))


def test_retry_no_520_do_cloudflare_e_falha_no_400(sem_espera: list[float]) -> None:
    respostas = iter([520, 503, 200])

    def responder(request: httpx.Request) -> httpx.Response:
        status = next(respostas)
        corpo = {"total_gazettes": 0, "gazettes": []} if status == 200 else None
        return httpx.Response(status, json=corpo)

    janela = qd.Janela(date(2024, 3, 1), date(2024, 3, 31))
    with qd.ClienteQueridoDiario(httpx.MockTransport(responder)) as cliente:
        assert cliente.pagina("museu", janela, 0).total == 0

    with (
        qd.ClienteQueridoDiario(
            httpx.MockTransport(lambda r: httpx.Response(400))
        ) as cliente,
        pytest.raises(httpx.HTTPStatusError),
    ):
        cliente.pagina("museu", janela, 0)


def test_resposta_sem_gazettes_falha(sem_espera: list[float]) -> None:
    api = httpx.MockTransport(lambda r: httpx.Response(200, json={"detail": "x"}))
    janela = qd.Janela(date(2024, 3, 1), date(2024, 3, 31))
    with (
        qd.ClienteQueridoDiario(api) as cliente,
        pytest.raises(ValueError, match="gazettes"),
    ):
        cliente.pagina("museu", janela, 0)


def test_resposta_sem_json_e_tentada_de_novo(sem_espera: list[float]) -> None:
    # A API às vezes devolve 200 sem corpo: é instabilidade, não formato novo.
    respostas = iter(
        [b"", b"<html>erro</html>", b'{"total_gazettes": 0, "gazettes": []}']
    )
    api = httpx.MockTransport(lambda r: httpx.Response(200, content=next(respostas)))
    janela = qd.Janela(date(2024, 3, 1), date(2024, 3, 31))
    with qd.ClienteQueridoDiario(api) as cliente:
        assert cliente.pagina("museu", janela, 0).total == 0
        assert cliente.chamadas == 3

    sempre_vazia = httpx.MockTransport(lambda r: httpx.Response(200, content=b""))
    with (
        qd.ClienteQueridoDiario(sempre_vazia) as cliente,
        pytest.raises(qd.ErroTransitorio, match="sem JSON"),
    ):
        cliente.pagina("museu", janela, 0)
    assert cliente.chamadas == qd.TENTATIVAS


def test_so_erro_de_rede_e_falha_de_rede() -> None:
    pedido = httpx.Request("GET", qd.URL_API)
    assert qd.falha_de_rede(qd.ErroTransitorio("503"))
    assert qd.falha_de_rede(httpx.ReadTimeout("lento", request=pedido))
    assert not qd.falha_de_rede(qd.ColetaInconsistente("não fecha"))
    assert not qd.falha_de_rede(
        httpx.HTTPStatusError("400", request=pedido, response=httpx.Response(400))
    )
    assert not qd.falha_de_rede(ValueError("a resposta não tem a lista 'gazettes'"))


def test_zero_so_vale_confirmado(sem_espera: list[float]) -> None:
    diarios = [_diario(date(2024, 3, 5), i) for i in range(2)]
    pedidos: list[httpx.Request] = []
    # A primeira resposta diz zero; a segunda, a verdade.
    respostas = iter([[], diarios])

    def responder(request: httpx.Request) -> httpx.Response:
        pedidos.append(request)
        achados = next(respostas)
        return httpx.Response(
            200, json={"total_gazettes": len(achados), "gazettes": achados}
        )

    gravadas: dict[str, bytes] = {}
    with qd.ClienteQueridoDiario(httpx.MockTransport(responder)) as cliente:
        coleta, linhas = qd.coletar(
            cliente, qd.Particao(2024, 3, "museu"), _HOJE, _gravador(gravadas)
        )
    assert coleta.total == len(linhas) == 2
    # As duas respostas ficam no raw, e o zero descartado não quebra a conferência.
    assert len(gravadas) == 2 and coleta.paginas[0]["reconsulta"]

    # Zero confirmado vale: duas chamadas, nenhuma linha.
    with qd.ClienteQueridoDiario(_api([], [])) as cliente:
        coleta, linhas = qd.coletar(
            cliente, qd.Particao(2024, 3, "museu"), _HOJE, _gravador({})
        )
    assert coleta.total == len(linhas) == 0 and cliente.chamadas == 2


def test_refazer_segue_da_coleta_mais_antiga() -> None:
    # Um run de refazer parou no meio: os meses refeitos têm coleta nova e vão
    # para o fim da fila; o próximo run começa pelo que ainda não foi refeito.
    antiga = datetime(2025, 1, 1, tzinfo=timezone.utc)
    refeita = datetime(2026, 11, 30, tzinfo=timezone.utc)
    coletadas = {
        qd.Particao(2020, m, "museu"): (refeita if m >= 7 else antiga)
        for m in range(1, 13)
    }
    pendentes = qd.a_coletar(_HOJE, coletadas, temas=["museu"], anos=[2020], refazer=True)
    assert [p.mes for p in pendentes] == [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]


@pytest.mark.skipif(
    os.environ.get("QUERIDO_DIARIO_REDE") != "1",
    reason="consulta a API de verdade; rode com QUERIDO_DIARIO_REDE=1",
)
def test_rede_um_mes_de_um_tema() -> None:
    gravadas: dict[str, bytes] = {}
    with qd.ClienteQueridoDiario() as cliente:
        coleta, linhas = qd.coletar(
            cliente, qd.Particao(2024, 3, "museu"), _HOJE, _gravador(gravadas)
        )
    assert len(linhas) == coleta.total
    assert gravadas

"""Planilhas do Eixo 3: o lugar na entrada, o que é recusado e a linha carregada."""

import io
from datetime import date
from typing import Any

import pytest

openpyxl = pytest.importorskip("openpyxl")
pytest.importorskip("python_calamine")

import cliente_eixo3_planilhas as eixo3  # noqa: E402

_HOJE = date(2026, 12, 16)
_LEG = "legislacao_planilha"
_PRE = "premiacoes_valor"
_CABECALHO_PRE = ["ano", "nome_premio", "valor_premio_individual", "link_edital"]
_EDITAL = [2023, "Prêmio A", 30000, "https://exemplo.gov.br/edital"]


def _xlsx(aba: str, *linhas: list[Any], outra_aba: str | None = None) -> bytes:
    livro = openpyxl.Workbook()
    livro.active.title = aba
    for linha in linhas:
        livro.active.append(linha)
    if outra_aba:
        livro.create_sheet(outra_aba).append(["nome", "cpf"])
    saida = io.BytesIO()
    livro.save(saida)
    return saida.getvalue()


def _normas(*linhas: dict[str, Any], sem: str | None = None) -> bytes:
    colunas = [c for c in (*eixo3.LEGISLACAO.colunas, "Ementa") if c != sem]
    return _xlsx("Normas", colunas, *([x.get(c) for c in colunas] for x in linhas))


def _key(nome: str, entidade: str = _LEG) -> str:
    return f"entrada/eixo3/{entidade}/{nome}"


# ── entrada ──────────────────────────────────────────────────────────────


def test_escolhe_a_versao_mais_recente_ou_a_pedida() -> None:
    keys = [
        _key(""),
        _key("versao=2026-10-14/"),
        _key("versao=2026-10-14/legislacao 26-10-14 corrigido.xlsx"),
        _key("versao=2026-09-01/antiga.ODS"),
    ]
    recente = eixo3.arquivo_da_entrada(keys, _LEG, hoje=_HOJE)
    assert recente and (recente.versao, recente.extensao) == ("2026-10-14", "xlsx")
    pedida = eixo3.arquivo_da_entrada(keys, _LEG, "2026-09-01", hoje=_HOJE)
    assert pedida and pedida.extensao == "ods"
    assert eixo3.arquivo_da_entrada(keys, _LEG, "2025-01-01", hoje=_HOJE) is None
    assert eixo3.arquivo_da_entrada(keys[:2], _LEG, hoje=_HOJE) is None


@pytest.mark.parametrize(
    ("nomes", "erro"),
    [
        (["planilha.xlsx"], "fora do caminho combinado"),
        (["versao=2026-10-14/planilha.csv"], "fora do caminho combinado"),
        (["versao=2026-13-40/planilha.xlsx"], "não é uma data"),
        (["versao=2027-01-01/planilha.xlsx"], "data futura"),
        (["versao=2026-10-14/a.xlsx", "versao=2026-10-14/b.xlsx"], "tem 2 arquivos"),
    ],
)
def test_arquivo_no_lugar_errado_falha(nomes: list[str], erro: str) -> None:
    with pytest.raises(eixo3.PlanilhaInvalida, match=erro):
        eixo3.arquivo_da_entrada(map(_key, nomes), _LEG, hoje=_HOJE)


# ── legislação ───────────────────────────────────────────────────────────


def test_legislacao_leva_a_aba_inteira_em_texto_e_pula_linha_vazia() -> None:
    norma = {"esfera": "Estadual", "uf": "RN", "ano": 2022, "Ementa": "Declara..."}
    conteudo = _normas(norma, {}, {**norma, "uf": "RJ", "ano": "2023"})
    linhas, preenchidas = eixo3.registros(conteudo, _LEG, "2026-10-14")
    assert preenchidas == len(linhas) == 2
    assert [(x["uf"], x["ano"], x["linha"]) for x in linhas] == [
        ("RN", "2022", "2"),
        ("RJ", "2023", "4"),
    ]
    assert linhas[0]["ementa"] == "Declara..." and linhas[0]["situacao"] is None
    assert {x["versao"] for x in linhas} == {"2026-10-14"}
    faltam = eixo3.ufs_sem_norma(linhas)
    assert len(faltam) == 25 and "RN" not in faltam


def test_legislacao_sem_coluna_do_capitulo_ou_com_ano_estranho_falha() -> None:
    with pytest.raises(eixo3.PlanilhaInvalida, match="categorias_ementa"):
        eixo3.registros(_normas({"ano": 2022}, sem="categorias_ementa"), _LEG, "v")
    with pytest.raises(eixo3.PlanilhaInvalida, match="nas linhas 3") as erro:
        eixo3.registros(
            _normas({"ano": 2022}, {"ano": "s/d", "Ementa": "Fulano"}), _LEG, "v"
        )
    assert "Fulano" not in str(erro.value)


# ── premiações ───────────────────────────────────────────────────────────


def test_premiacoes_aceita_so_as_colunas_do_edital() -> None:
    linhas, _ = eixo3.registros(_xlsx("premios", _CABECALHO_PRE, _EDITAL), _PRE, "v")
    assert linhas[0]["valor_premio_individual"] == "30000"
    com_nome = _xlsx("premios", [*_CABECALHO_PRE, "CPF"], [*_EDITAL, "0"])
    with pytest.raises(eixo3.PlanilhaInvalida, match="cpf.*não entra nesta carga"):
        eixo3.registros(com_nome, _PRE, "v")


def test_premiacoes_recusa_coluna_premiados_com_texto() -> None:
    lista = _xlsx(
        "premios", [*_CABECALHO_PRE, "premiados"], [*_EDITAL, "Fulana - 000.000.000-00"]
    )
    with pytest.raises(eixo3.PlanilhaInvalida, match="premiados") as erro:
        eixo3.registros(lista, _PRE, "v")
    assert "Fulana" not in str(erro.value)


def test_premiacoes_recusa_arquivo_com_outra_aba() -> None:
    outra = _xlsx("premios", _CABECALHO_PRE, _EDITAL, outra_aba="Premiados")
    with pytest.raises(eixo3.PlanilhaInvalida, match="só pode ter a aba") as erro:
        eixo3.registros(outra, _PRE, "v")
    assert "Premiados" not in str(erro.value)
    # A legislação não tem essa trava: a planilha da equipe tem outras abas.
    linhas, _ = eixo3.registros(
        _xlsx(
            "Normas", list(eixo3.LEGISLACAO.colunas), [None, None, 2022], outra_aba="X"
        ),
        _LEG,
        "v",
    )
    assert linhas[0]["ano"] == "2022"


@pytest.mark.parametrize(
    ("nome", "link", "erro"),
    [
        (None, "https://exemplo.gov.br", "nome_premio vazio nas linhas 2"),
        ("Prêmio A", None, "link_edital vazio"),
        ("Prêmio A", "exemplo.gov.br", "não é endereço"),
    ],
)
def test_premiacoes_exige_nome_e_link(
    nome: str | None, link: str | None, erro: str
) -> None:
    linha = [2023, nome, 30000, link]
    with pytest.raises(eixo3.PlanilhaInvalida, match=erro):
        eixo3.registros(_xlsx("premios", _CABECALHO_PRE, linha), _PRE, "v")


def test_coluna_vazia_que_sobra_no_excel_nao_conta() -> None:
    conteudo = _xlsx("premios", [*_CABECALHO_PRE, None, " "], [*_EDITAL, None, " "])
    linhas, _ = eixo3.registros(conteudo, _PRE, "v")
    assert set(linhas[0]) == {*_CABECALHO_PRE, "linha", "versao"}
    sem_titulo = _xlsx("premios", [*_CABECALHO_PRE, None], [*_EDITAL, "Fulano"])
    with pytest.raises(eixo3.PlanilhaInvalida, match="coluna_5") as erro:
        eixo3.registros(sem_titulo, _PRE, "v")
    assert "Fulano" not in str(erro.value)


@pytest.mark.parametrize("valor", ["10.000", "R$ 10.000,00", None])
def test_premiacoes_recusa_valor_que_nao_e_numero(valor: str | None) -> None:
    linha = [2023, "Prêmio A", valor, "https://exemplo.gov.br"]
    with pytest.raises(eixo3.PlanilhaInvalida, match="não é número nas linhas 2"):
        eixo3.registros(_xlsx("premios", _CABECALHO_PRE, linha), _PRE, "v")


def test_premiacoes_recusa_dois_editais_no_mesmo_ano() -> None:
    with pytest.raises(eixo3.PlanilhaInvalida, match="2023"):
        eixo3.registros(_xlsx("premios", _CABECALHO_PRE, _EDITAL, _EDITAL), _PRE, "v")


def test_arquivo_que_nao_e_a_planilha_falha() -> None:
    with pytest.raises(eixo3.PlanilhaInvalida, match="não abre"):
        eixo3.registros(b"<html>", _LEG, "v")
    with pytest.raises(eixo3.PlanilhaInvalida, match="não tem a aba Normas"):
        eixo3.registros(_xlsx("Outra", ["a"]), _LEG, "v")
    with pytest.raises(eixo3.PlanilhaInvalida, match="só tem o cabeçalho"):
        eixo3.registros(_normas(), _LEG, "v")

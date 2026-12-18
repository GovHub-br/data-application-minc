"""Planilhas montadas pela equipe do Eixo 3 do Cultura em Números.

As premiações são da issue #304; a legislação, da #313.

Duas bases do capítulo 3 só existem em planilha. O conteúdo é público, mas
ninguém o publica pronto para baixar:

- ``legislacao_planilha``: normas sobre patrimônio, arquivos, acervos e memória,
  estaduais (2022 em diante) e federais. É a planilha
  ``legislacao_patrimonio_2022__26-10-14_corrigido.xlsx``, aba ``Normas``, que a
  equipe coletou dos portais das UFs e classificou por tema;
- ``premiacoes_valor``: o valor do prêmio individual de cada edital de culturas
  populares (gráfico 3.2), montado a partir dos editais.

Por isso uma pessoa coloca o arquivo no MinIO, neste caminho, e a DAG parte dele::

    entrada/eixo3/<entidade>/versao=AAAA-MM-DD/<nome>.xlsx

A versão é a data que a equipe dá à planilha (a da legislação está no nome do
arquivo: ``26-10-14`` é 2026-10-14). Um arquivo por versão, em xlsx ou ods. O proxy
do MinIO recusa envio acima de 1 MiB: arquivo maior quem coloca é quem administra
o servidor.

**A legislação não se soma à da API.** A ``legislacao_estadual_dag`` (issue #299)
traz todas as normas de 14 estados, e esta traz só as do tema, com as colunas de
classificação da equipe. A ementa pode citar nome de pessoa: não vai para o log.

**Premiações.** O arquivo tem só a aba ``premios``, com uma linha por edital e
só as colunas de ``PREMIACOES``, todas preenchidas. Aba ou coluna a mais faz a
carga falhar antes de gravar qualquer coisa, nem no raw: a lista de premiados tem
dado pessoal e não entra aqui. O link do edital é o que permite conferir o valor
depois. O valor tem de ser número na planilha, porque "10.000" em texto tanto pode
ser dez mil como dez.
"""

from __future__ import annotations

import io
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any

from schemas_minc import FONTE_EIXO3
from seeds_carga import linhas_para_registros, normalizar_colunas, texto_da_celula

PREFIXO_ENTRADA = f"entrada/{FONTE_EIXO3}/"
COLUNA_VERSAO = "versao"
# Número da linha na planilha; o cabeçalho é a 1.
COLUNA_LINHA = "linha"
UFS = frozenset(
    "AC AL AM AP BA CE DF ES GO MA MG MS MT PA PB PE PI PR RJ RN RO RR RS SC SE SP "
    "TO".split()
)

_NA_ENTRADA = re.compile(r"versao=(\d{4}-\d{2}-\d{2})/[^/]+\.(xlsx|ods)", re.IGNORECASE)
_ANO = re.compile(r"(19|20)\d{2}")
_VALOR = re.compile(r"\d+(\.\d{1,2})?")
_PREENCHIDO = re.compile(r".+", re.DOTALL)
_LINK = re.compile(r"https?://\S+")

Registro = dict[str, str | None]


class PlanilhaInvalida(ValueError):
    """O arquivo não está onde devia ou não é a planilha que a carga conhece."""


@dataclass(frozen=True)
class Arquivo:
    """Uma planilha na pasta de entrada."""

    entidade: str
    versao: str
    key: str
    extensao: str


@dataclass(frozen=True)
class Planilha:
    """O que se espera de cada planilha.

    Com ``so_estas``, o arquivo só pode ter a aba ``aba``, e a aba só as
    ``colunas``.
    """

    entidade: str
    aba: str
    colunas: tuple[str, ...]
    conferir: Callable[[list[Registro]], None]
    so_estas: bool = False

    @property
    def tabela(self) -> str:
        return f"{FONTE_EIXO3}_{self.entidade}"


def _linhas_fora(linhas: list[Registro], coluna: str, padrao: re.Pattern[str]) -> str:
    """Os números das primeiras linhas em que ``coluna`` não segue ``padrao``."""
    fora = [str(x[COLUNA_LINHA]) for x in linhas if not padrao.fullmatch(x[coluna] or "")]
    return ", ".join(fora[:10]) + (" e outras" if len(fora) > 10 else "")


def _conferir_ano(linhas: list[Registro]) -> None:
    if fora := _linhas_fora(linhas, "ano", _ANO):
        raise PlanilhaInvalida(f"ano que não é um ano nas linhas {fora}")


def _conferir_premiacoes(linhas: list[Registro]) -> None:
    _conferir_ano(linhas)
    if fora := _linhas_fora(linhas, "valor_premio_individual", _VALOR):
        raise PlanilhaInvalida(
            f"valor_premio_individual que não é número nas linhas {fora}: use uma "
            "célula numérica, sem R$ nem ponto de milhar"
        )
    if fora := _linhas_fora(linhas, "nome_premio", _PREENCHIDO):
        raise PlanilhaInvalida(f"nome_premio vazio nas linhas {fora}")
    if fora := _linhas_fora(linhas, "link_edital", _LINK):
        raise PlanilhaInvalida(
            f"link_edital vazio ou que não é endereço http(s) nas linhas {fora}"
        )
    anos = [x["ano"] for x in linhas]
    if repetidos := sorted({str(a) for a in anos if anos.count(a) > 1}):
        raise PlanilhaInvalida(f"mais de um edital nos anos {repetidos}")


LEGISLACAO = Planilha(
    "legislacao_planilha",
    "Normas",
    # As colunas de classificação da equipe, sem as quais a planilha não serve
    # para separar as normas por tema. As outras da aba também são carregadas. Se
    # a legislação dos 13 estados vem desta planilha ou de coletores é a #313.
    (
        "esfera",
        "uf",
        "ano",
        "tipo_norma",
        "situacao",
        "ato_proprio_do_tema",
        "categorias_ementa",
        "comunidades_tradicionais",
    ),
    _conferir_ano,
)
PREMIACOES = Planilha(
    "premiacoes_valor",
    "premios",
    ("ano", "nome_premio", "valor_premio_individual", "link_edital"),
    _conferir_premiacoes,
    so_estas=True,
)
PLANILHAS: dict[str, Planilha] = {p.entidade: p for p in (LEGISLACAO, PREMIACOES)}


def prefixo_entrada(entidade: str) -> str:
    return f"{PREFIXO_ENTRADA}{entidade}/"


def arquivo_da_entrada(
    keys: Iterable[str],
    entidade: str,
    versao: str | None = None,
    hoje: date | None = None,
) -> Arquivo | None:
    """O arquivo de ``versao``, ou da mais recente; ``None`` se não há nenhum.

    Falha com arquivo fora do caminho combinado, em vez de pular: senão quem o
    colocou veria a DAG verde sem a carga.
    """
    prefixo = prefixo_entrada(entidade)
    por_versao: dict[str, list[Arquivo]] = {}
    for key in keys:
        if key.endswith("/"):  # a "pasta" que o console do MinIO cria
            continue
        achado = _NA_ENTRADA.fullmatch(key.removeprefix(prefixo))
        if achado is None:
            raise PlanilhaInvalida(
                f"{key} está fora do caminho combinado: "
                f"{prefixo}versao=AAAA-MM-DD/<nome>.xlsx (ou .ods)"
            )
        try:
            data = date.fromisoformat(achado[1])
        except ValueError as erro:
            raise PlanilhaInvalida(f"{key}: a versão não é uma data") from erro
        if data > (hoje or date.today()):
            raise PlanilhaInvalida(f"{key}: a versão é uma data futura")
        por_versao.setdefault(achado[1], []).append(
            Arquivo(entidade, achado[1], key, achado[2].lower())
        )
    escolhida = versao or max(por_versao, default=None)
    if escolhida is None or escolhida not in por_versao:
        return None
    arquivos = por_versao[escolhida]
    if len(arquivos) > 1:
        raise PlanilhaInvalida(
            f"{prefixo}versao={escolhida}/ tem {len(arquivos)} arquivos; deixe um só"
        )
    return arquivos[0]


def _linhas_da_aba(conteudo: bytes, aba: str, so_esta: bool) -> list[list[Any]]:
    from python_calamine import CalamineError, CalamineWorkbook

    try:
        livro = CalamineWorkbook.from_filelike(io.BytesIO(conteudo))
    except CalamineError as erro:
        raise PlanilhaInvalida("o arquivo não abre como planilha") from erro
    if aba not in livro.sheet_names:
        raise PlanilhaInvalida(f"a planilha não tem a aba {aba}: {livro.sheet_names}")
    if so_esta and (outras := [a for a in livro.sheet_names if a != aba]):
        raise PlanilhaInvalida(
            f"o arquivo só pode ter a aba {aba}; tem também {len(outras)} outra(s). "
            "Dado de premiado não entra nesta carga, nem no raw: se for o caso, "
            "apague o arquivo da pasta de entrada"
        )
    linhas: list[list[Any]] = livro.get_sheet_by_name(aba).to_python(
        skip_empty_area=False
    )
    # Coluna sem cabeçalho e sem nenhum valor é sobra do Excel (um espaço numa
    # célula, por exemplo), não dado.
    usadas = [
        i
        for i, coluna in enumerate(zip(*linhas))
        if any(texto_da_celula(celula) is not None for celula in coluna)
    ]
    return [[linha[i] for i in usadas] for linha in linhas]


def registros(conteudo: bytes, entidade: str, versao: str) -> tuple[list[Registro], int]:
    """As linhas da planilha, em texto, e quantas linhas preenchidas a aba tem.

    A contagem é feita nas células, antes da conversão, para a conferência da carga.
    """
    planilha = PLANILHAS[entidade]
    linhas = _linhas_da_aba(conteudo, planilha.aba, planilha.so_estas)
    if not linhas:
        raise PlanilhaInvalida(f"a aba {planilha.aba} está vazia")
    colunas = normalizar_colunas(linhas[0])
    if faltam := [c for c in planilha.colunas if c not in colunas]:
        raise PlanilhaInvalida(f"a aba {planilha.aba} não tem as colunas {faltam}")
    if reservadas := {COLUNA_VERSAO, COLUNA_LINHA} & set(colunas):
        raise PlanilhaInvalida(f"a planilha já tem as colunas {sorted(reservadas)}")
    if planilha.so_estas and (
        a_mais := [c for c in colunas if c not in planilha.colunas]
    ):
        raise PlanilhaInvalida(
            f"a aba {planilha.aba} só pode ter as colunas "
            f"{sorted(planilha.colunas)}; veio também {a_mais}. Dado de premiado "
            "não entra nesta carga: se for o caso, apague o arquivo da pasta de entrada"
        )
    preenchidas = sum(
        any(texto_da_celula(celula) is not None for celula in linha)
        for linha in linhas[1:]
    )
    saida: list[Registro] = []
    for numero, linha in enumerate(linhas[1:], start=2):
        for registro in linhas_para_registros(colunas, [linha]):
            saida.append({**registro, COLUNA_LINHA: str(numero), COLUNA_VERSAO: versao})
    if not saida:
        raise PlanilhaInvalida(f"a aba {planilha.aba} só tem o cabeçalho")
    planilha.conferir(saida)
    return saida, preenchidas


def ufs_sem_norma(linhas: Iterable[Mapping[str, str | None]]) -> list[str]:
    """As UFs sem nenhuma linha estadual na planilha de legislação."""
    com_norma = {x["uf"] for x in linhas if (x["esfera"] or "").lower() == "estadual"}
    return sorted(uf for uf in UFS if uf not in com_norma)

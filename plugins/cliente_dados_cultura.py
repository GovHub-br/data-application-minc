"""Planilhas do portal de dados abertos do MinC (dados.cultura.gov.br, CKAN):
a lista de entes do SNC e o cadastro de bibliotecas do SNBP.

O primeiro recurso é a "Lista de municípios que compõem o SNC", o export da
Plataforma do Sistema Nacional de Cultura que os scripts do Eixo 1 do Cultura
em Números leem (``SNC.R`` e ``snc_figuras_tabelas.R``). Ela traz estados e
municípios na mesma aba, uma linha por ente: adesão, lei do sistema, órgão
gestor, conselho, fundo e plano de cultura, com PIB, IDH e população.

Conferido em 05/11/2026, na versão publicada em 28/05/2026: 5.595 linhas, um
``Cod.IBGE`` por linha, 56 colunas, as mesmas da planilha interna dos
scripts. A versão publicada estava atrasada: a última atualização de ente
era de 24/02/2026, com 3.749 adesões publicadas, contra 3.945 na planilha
interna de outubro.

**Nem toda linha é um ente, nem todo município está lá.** São 27 UFs, 5.567
municípios e uma linha que não é ente: ``Cod.IBGE`` "Não cadastrado", UF "Não
encontrada", situação "Nao possui adesão". A validação de ``registros`` a
deixa passar, porque o código não é vazio nem repetido, então ela entra nas
contas por situação (é uma das 1.715 sem adesão). Contra os 5.571 municípios
do IBGE, faltam Boa Esperança do Norte/MT (5101837), Santa Isabel/GO
(5219357), Fernando de Noronha/PE (2605459) e Brasília (5300108); o DF vem só
como UF (53). Percentual de adesão depende de qual denominador se usa.

**Dados que pedem cuidado.** Além dos indicadores, a planilha traz por ente,
em colunas que nenhum script do Eixo 1 lê (contagens da versão de 28/05/2026;
nas outras linhas vem "Não cadastrado"):

- dados bancários, com agência e conta: do órgão gestor de cultura (279
  linhas) e do fundo de cultura (413);
- CNPJ: do ente (5.328), do órgão gestor (388) e do fundo de cultura (621);
- nome do prefeito (5.328) e do gestor de cultura (4.150);
- endereço, bairro e CEP do cadastro do ente.

São dados que a Plataforma SNC publica sobre órgãos e agentes públicos. Vão
para o raw, o Parquet e ``seeds`` como vieram, e não entram em log.
``DADOS_SENSIVEIS`` lista essas colunas: quem modelar, cruzar ou expor a
tabela começa por ela.

**Nomes cortados no Postgres.** Três colunas passam de 63 caracteres, e o
Postgres corta o nome sem avisar. No Parquet elas têm o nome inteiro; em
``seeds``, e portanto no dbt, o nome cortado:

- ``conselho_de_cultura_possui_mesma_lei_do_sistema_municipal_de_cultura``
  vira ``conselho_de_cultura_possui_mesma_lei_do_sistema_municipal_de_cu``;
- ``fundo_de_cultura_possui_mesma_lei_do_sistema_municipal_de_cultura``
  vira ``fundo_de_cultura_possui_mesma_lei_do_sistema_municipal_de_cultu``;
- ``participou_de_algum_programa_de_formacao_de_gestores_e_conselheiros_culturais``
  vira ``participou_de_algum_programa_de_formacao_de_gestores_e_conselhe``.

O segundo recurso é o "Cadastro de Bibliotecas SNBP 2025-2026", do conjunto
"Mapa das Bibliotecas Públicas" (Sistema Nacional de Bibliotecas Públicas),
uma linha por biblioteca pública ou comunitária: região, UF, município,
vínculo, tipo, nome, endereço, bairro e CEP. É a fonte aberta do que o Eixo 5
conta como bibliotecas por município (``03_processamento_sefli.R``).

Conferido em 25/11/2026, na versão publicada em 03/07/2026: 4.691 linhas, 9
colunas, 3.748 do tipo "PÚBLICA" e 943 "COMUNITÁRIA".

**Não é a planilha do Eixo 5.** O script do Eixo 5 lê
``bibliotecas_base_final.xlsx``, que não está versionada. Contra a saída dele
(``Bibliotecas_SEFLI_Consolidado.csv``, 4.366 bibliotecas), esta versão tem
4.687 bibliotecas em municípios da MUNIC, a mesma contagem em 5.059 dos 5.570
municípios, mais bibliotecas em 379 e menos em 132. É o mesmo cadastro em
outra versão ou recorte: os números do capítulo não saem daqui sem conferir.

**O dicionário publicado descreve outro arquivo.** Ele fala de um CSV com 8
campos e 4.693 registros, com a UF por extenso. O XLSX tem 9 colunas (a
primeira é ``Região``) e 4.691 linhas. A UF vem por extenso ("MINAS GERAIS")
e não há código IBGE do município: o cruzamento com outras bases é pelo nome
do município e da UF, como o Eixo 5 faz. Mesmo com as duas correções de
grafia do script do Eixo 5, quatro nomes não casam com a MUNIC:
``LAFAYETE COUTINHO``/BA, ``LAGEDO DO TABOCAL``/BA, ``VALENTIM GENTIL SP``/SP
e ``FERNANDO DE NORONHA``/PE.

**Não há identificador.** Nenhuma coluna é única: o nome da biblioteca se
repete em 372 linhas. A chave é ``uf``, ``nome_municipio`` e
``nome_da_biblioteca``, única nessa versão. A unicidade é conferida sem
espaço sobrando e sem diferença de caixa (``_comparavel``), para que a mesma
biblioteca escrita duas vezes com um espaço a mais não passe como duas; o
valor gravado continua como veio, e 126 nomes da versão de 03/07/2026 têm
espaço sobrando, a tirar na silver. Se uma versão futura repetir a
combinação, a carga falha e a chave precisa ser revista.

**Endereço.** Biblioteca comunitária pode funcionar na casa de quem a mantém,
então endereço, bairro e CEP estão em ``DADOS_SENSIVEIS``.

``RECURSOS`` lista cada planilha pelo id do recurso no CKAN. A URL e a versão
vêm do ``package_show``: o CKAN troca a URL quando o arquivo é republicado, e
a versão é o dia do ``last_modified`` do recurso. Sem ``last_modified`` a
carga falha em vez de adivinhar: o ``created`` não muda quando o arquivo é
substituído, e o ``metadata_modified`` do pacote muda a cada edição de
metadado (estava em 08/09/2026, com o arquivo de 28/05/2026), o que criaria
versões que não existem.
"""

import io
import logging
import time
from dataclasses import dataclass
from typing import Any

import requests

from seeds_carga import linhas_para_registros, normalizar_colunas

URL_CKAN = "https://dados.cultura.gov.br/api/3/action"
COLUNA_VERSAO = "versao"


@dataclass(frozen=True)
class Recurso:
    conjunto: str
    recurso_id: str
    # Colunas que identificam a linha, juntas; a conversão falha se alguma
    # vier vazia ou se a combinação se repetir, porque aí a planilha publicada
    # mudou de forma.
    chave: tuple[str, ...]
    minimo_de_linhas: int


RECURSOS: dict[str, Recurso] = {
    "snc_entes": Recurso(
        "sistema-nacional-de-cultura",
        "7b9f3c2a-03ed-4e6c-ac9a-d63f5ed47472",
        chave=("cod_ibge",),
        # 27 UFs e cerca de 5,6 mil municípios; bem menos que isso é arquivo
        # cortado.
        minimo_de_linhas=5_000,
    ),
    "snbp_bibliotecas": Recurso(
        "sistema-nacional-de-bibliotecas-publicas-snbp",
        "c8d4adaa-63fb-40f1-b9a5-0aebd07af280",
        # Não há identificador; ver a docstring do módulo.
        chave=("uf", "nome_municipio", "nome_da_biblioteca"),
        # 4.691 na versão de 03/07/2026.
        minimo_de_linhas=4_000,
    ),
}


# Colunas de cada recurso com dado bancário, CNPJ, nome de pessoa ou endereço,
# pelo nome normalizado. Ficam na tabela como vieram (decisão do PR #148): a
# lista existe para quem for usar a tabela saber o que ela carrega. O teste com
# rede confere que todas continuam na planilha publicada.
DADOS_SENSIVEIS: dict[str, dict[str, tuple[str, ...]]] = {
    "snc_entes": {
        "dados bancários (agência e conta)": (
            "dados_bancarios_do_orgao_gestor_de_cultura",
            "dados_bancarios_do_fundo_de_cultura",
        ),
        "CNPJ": (
            "cnpj_ente_federado",
            "cnpj_do_orgao_gestor_de_cultura",
            "cnpj_do_fundo_de_cultura",
        ),
        "nome de pessoa": ("prefeito", "gestor_de_cultura"),
        "endereço": ("endereco", "bairro", "cep"),
    },
    "snbp_bibliotecas": {
        "endereço": ("endereco", "bairro", "cep"),
    },
}


def tabela_seeds(entidade: str) -> str:
    return f"dados_cultura_{entidade}"


# O portal devolve 500 de vez em quando e responde na tentativa seguinte
# (conferido em 03/11/2026: um 500 e sete 200 seguidos no mesmo arquivo).
_TENTATIVAS = 3
_ESPERA_S = 5.0


def _get(url: str, timeout: int, **kwargs: Any) -> requests.Response:
    for tentativa in range(1, _TENTATIVAS + 1):
        resposta = requests.get(url, timeout=timeout, **kwargs)
        if resposta.status_code < 500 or tentativa == _TENTATIVAS:
            resposta.raise_for_status()
            return resposta
        logging.warning(
            "[cliente_dados_cultura] %s: %d, tentativa %d de %d",
            url,
            resposta.status_code,
            tentativa,
            _TENTATIVAS,
        )
        time.sleep(_ESPERA_S * tentativa)
    raise AssertionError("inalcançável")


def descrever(recurso: Recurso, timeout: int = 60) -> dict[str, Any]:
    """URL e versão do recurso (o dia do ``last_modified``), pelo ``package_show``.

    Falha sem ``last_modified``: ver a docstring do módulo.
    """
    resposta = _get(f"{URL_CKAN}/package_show", timeout, params={"id": recurso.conjunto})
    pacote = resposta.json()["result"]
    for item in pacote["resources"]:
        if item["id"] == recurso.recurso_id:
            modificado = item.get("last_modified")
            if not modificado:
                raise ValueError(
                    f"recurso {recurso.recurso_id} sem last_modified no CKAN: "
                    "sem ele não há como saber a versão do arquivo"
                )
            return {"url": item["url"], "versao": modificado[:10]}
    raise ValueError(f"recurso {recurso.recurso_id} não está mais em {recurso.conjunto}")


def baixar(url: str, timeout: int = 300) -> bytes:
    resposta = _get(url, timeout)
    logging.info("[cliente_dados_cultura] %s: %d bytes", url, len(resposta.content))
    return resposta.content


def linhas_da_planilha(conteudo: bytes) -> list[list[Any]]:
    """As linhas da primeira aba. O recurso diz XLS, mas o arquivo é xlsx: o
    ``calamine`` reconhece pelo conteúdo, não pela extensão."""
    from python_calamine import CalamineWorkbook

    livro = CalamineWorkbook.from_filelike(io.BytesIO(conteudo))
    linhas: list[list[Any]] = livro.get_sheet_by_name(livro.sheet_names[0]).to_python(
        skip_empty_area=False
    )
    return linhas


def _comparavel(valor: str | None) -> str:
    """O valor sem espaço nas pontas ou repetido e sem diferença de caixa, só
    para comparar chaves: "Biblioteca X " e "BIBLIOTECA X" são a mesma."""
    return " ".join((valor or "").split()).casefold()


def registros(
    recurso: Recurso, linhas: list[list[Any]], versao: str
) -> list[dict[str, str | None]]:
    """Um registro por linha, com o cabeçalho normalizado e a versão do arquivo.

    Falha se faltar uma coluna da chave, se uma delas vier vazia, se a
    combinação se repetir, ou se vier menos linha que o esperado: em qualquer
    desses casos o arquivo publicado não é mais o que a carga conhece. A
    repetição é conferida sem espaço sobrando e sem diferença de caixa; os
    valores dos registros não mudam. O erro não mostra o valor da chave, que
    pode ser nome ou endereço.
    """
    if not linhas:
        raise ValueError("planilha vazia")
    colunas = normalizar_colunas(linhas[0])
    if COLUNA_VERSAO in colunas:
        raise ValueError(f"a planilha já tem coluna {COLUNA_VERSAO}")
    faltando = [c for c in recurso.chave if c not in colunas]
    if faltando:
        raise ValueError(
            f"a planilha não tem a coluna {', '.join(faltando)}: {colunas[:8]}"
        )
    saida = [
        {**r, COLUNA_VERSAO: versao} for r in linhas_para_registros(colunas, linhas[1:])
    ]
    nome_chave = " + ".join(recurso.chave)
    chaves = [tuple(r[c] for c in recurso.chave) for r in saida]
    if any(None in c for c in chaves):
        raise ValueError(f"{nome_chave} vazio em alguma linha")
    comparaveis = {tuple(_comparavel(v) for v in c) for c in chaves}
    if len(comparaveis) != len(chaves):
        raise ValueError(f"{nome_chave} repetido na planilha")
    if len(saida) < recurso.minimo_de_linhas:
        raise ValueError(
            f"{len(saida)} linhas, esperava ao menos {recurso.minimo_de_linhas}"
        )
    return saida

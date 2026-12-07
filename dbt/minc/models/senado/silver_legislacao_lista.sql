{{ config(materialized="table") }}

-- Silver senado — legislacao_lista: as leis, leis complementares e decretos
-- federais (com e sem número) que o Senado lista por tipo e ano de assinatura, com
-- a ementa. Tipada, uma linha por norma.
-- Origem: bronze_legislacao_lista, cópia fiel de senado.legislacao_lista (toda
-- coluna varchar), e silver_senado_arquivos, para saber qual listagem vale.
--
-- Fica a listagem mais recente de cada tipo e ano (a de buscado_em mais recente;
-- empate pela key). A DAG lista de novo o ano corrente a cada run, até o ano
-- fechar, e guarda todas: a mesma norma aparece uma vez por listagem. Ficar só
-- com a mais recente é deduplicar a repetição da extração (ADR 0015, decisão 3),
-- e é o mesmo critério da DAG para decidir que detalhe falta baixar
-- (senado_legislacao.ultimas_listagens). É a listagem inteira, e não a última
-- linha de cada norma: norma que sai da listagem do Senado sai daqui.
--
-- Só entra listagem registrada em arquivos, ou seja, carregada inteira. Se a
-- carga caiu no meio e o arquivo foi carregado de novo, as linhas se repetem com
-- o mesmo (_arquivo, _item): fica uma, a de menor md5 da linha, como na
-- siconfi_tentativa_valida.
--
-- Nomes em snake_case (normanome vira norma_nome). Tipos medidos em 07/12/2026,
-- exigindo 100% dos valores preenchidos casando: id, _item e sequencia só
-- dígitos, dataassinatura em dd/mm/aaaa (data_texto, que transforma data que não
-- existe em nulo). numero fica texto: é o número da norma como o Senado escreve,
-- e é como texto que o Eixo 3 o compara. complemento não está nas colunas com
-- que a tabela nasce (a carga a cria quando a API a manda), então é procurada na
-- tabela de origem (origem_da_bronze) e fica nula se não existir.
--
-- Nenhuma coluna é dado pessoal: são atos públicos.
{% set colunas_de = (
    origem_da_bronze("bronze_legislacao_lista")
    if execute
    else ref("bronze_legislacao_lista")
) %}
with
    bronze as (select * from {{ ref("bronze_legislacao_lista") }}),

    arquivos as (
        select arquivo, tipo_listagem, ano, buscado_em, run_id
        from {{ ref("silver_senado_arquivos") }}
        where entidade = 'legislacao_lista'
    ),

    ultimas as (
        select arquivo, tipo_listagem, ano, buscado_em, run_id
        from
            (
                select
                    *,
                    row_number() over (
                        partition by tipo_listagem, ano
                        order by buscado_em desc nulls last, arquivo desc
                    ) as _ordem
                from arquivos
            ) as ordenado
        where _ordem = 1
    ),

    linhas as (
        select
            b.*,
            u.tipo_listagem,
            u.ano as ano_listagem,
            u.buscado_em,
            u.run_id,
            row_number() over (
                partition by b._arquivo, b._item order by md5(b::text)
            ) as _repeticao
        from bronze as b
        inner join ultimas as u on b._arquivo = u.arquivo
    )

select
    {{ bronze_inteiro(texto_limpo("id"), "bigint") }} as id,
    {{ texto_limpo("tipo") }} as tipo,
    {{ texto_limpo("descricao") }} as descricao,
    {{ texto_limpo("numero") }} as numero,
    {{ texto_limpo("norma") }} as norma,
    {{ texto_limpo("normanome") }} as norma_nome,
    {{ texto_limpo("ementa") }} as ementa,
    {{ data_texto(texto_limpo("dataassinatura")) }} as data_assinatura,
    {{ bronze_inteiro(texto_limpo("anoassinatura")) }} as ano_assinatura,
    {{ texto_limpo("apelido") }} as apelido,
    {{ bronze_inteiro(texto_limpo("sequencia")) }} as sequencia,
    {{ texto_limpo(coalesce_por_nome(colunas_de, ["complemento"])) }} as complemento,
    tipo_listagem,
    ano_listagem,
    _arquivo,
    {{ bronze_inteiro("_item") }} as _item,
    buscado_em,
    run_id
from linhas
where _repeticao = 1

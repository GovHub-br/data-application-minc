{{ config(materialized="table") }}

-- Silver senado — legislacao_detalhe: o detalhe de cada norma federal (a
-- identificação, a ementa e a observação), tipado, uma linha por norma. As seções
-- do detalhe (publicações, alterações, dispositivos, indexação, classe) estão em
-- silver_legislacao_detalhe_secoes, ligadas por id.
-- Origem: bronze_legislacao_detalhe, cópia fiel de senado.legislacao_detalhe
-- (toda coluna varchar), e silver_senado_arquivos, para saber qual detalhe vale.
--
-- Cada norma é baixada uma vez, mas dois runs ao mesmo tempo podem baixar o mesmo
-- id (no teste local de 10/11/2026, 58 normas tinham dois detalhes). Fica o
-- detalhe de buscado_em mais recente; empate pela key e, se o mesmo arquivo foi
-- carregado duas vezes, pela linha de menor md5. Só entra detalhe registrado em
-- arquivos, ou seja, carregado inteiro.
--
-- Fica também a norma que não está mais na listagem mais recente: tirar daqui o
-- que o Senado deixou de listar é escolha de quem consome. O teste de
-- relationship com silver_legislacao_lista avisa (warn) quando isso acontece.
--
-- Os campos de identificacao__ perdem o prefixo e vão para snake_case
-- (identificacao__normanome vira norma_nome). Tipos medidos em 07/12/2026: id e
-- sequencia só dígitos, data de assinatura em dd/mm/aaaa (data_texto). numero fica
-- texto, como na silver_legislacao_lista. situacao, complemento, lista e data de
-- atualização não estão nas colunas com que a tabela nasce: a carga as cria
-- quando a API as manda, então são procuradas na tabela de origem
-- (origem_da_bronze) e ficam nulas se não existirem. No HML, em 07/12/2026, as
-- quatro existiam: situacao "R" em 12.634 das 40.199 normas; lista, texto curto
-- em 1.247 decretos de 1988 a 1998; dataAtualizacao em 54, ISO com Z.
-- Rodando este modelo sozinho (dbt build --select ...), uma coluna que a carga
-- acabou de criar na source pode faltar na view bronze_legislacao_detalhe: o select * de
-- uma view do Postgres é congelado quando ela é criada. Recrie a bronze antes
-- (--select +silver_legislacao_detalhe); a cosmos já faz isso.
--
-- Nenhuma coluna é dado pessoal: são atos públicos, e a observação cita a
-- autoria (o Poder Executivo ou o parlamentar, no exercício do mandato).
{% set colunas_de = (
    origem_da_bronze("bronze_legislacao_detalhe")
    if execute
    else ref("bronze_legislacao_detalhe")
) %}
with
    bronze as (select * from {{ ref("bronze_legislacao_detalhe") }}),

    arquivos as (
        select arquivo, tipo_listagem, ano, buscado_em, run_id
        from {{ ref("silver_senado_arquivos") }}
        where entidade = 'legislacao_detalhe'
    ),

    candidatos as (
        select
            b.*,
            a.tipo_listagem,
            a.ano as ano_listagem,
            a.buscado_em,
            a.run_id,
            row_number() over (
                partition by {{ texto_limpo("b.id") }}
                order by a.buscado_em desc nulls last, b._arquivo desc, md5(b::text)
            ) as _ordem
        from bronze as b
        inner join arquivos as a on b._arquivo = a.arquivo
    )

select
    {{ bronze_inteiro(texto_limpo("id"), "bigint") }} as id,
    {{ texto_limpo("identificacao__tipo") }} as tipo,
    {{ texto_limpo("identificacao__descricao") }} as descricao,
    {{ texto_limpo("identificacao__numero") }} as numero,
    {{ texto_limpo("identificacao__norma") }} as norma,
    {{ texto_limpo("identificacao__normanome") }} as norma_nome,
    {{ data_texto(texto_limpo("identificacao__dataassinatura")) }} as data_assinatura,
    {{ texto_limpo("identificacao__apelido") }} as apelido,
    {{ texto_limpo("identificacao__urldocumento") }} as url_documento,
    {{ bronze_inteiro(texto_limpo("identificacao__sequencia")) }} as sequencia,
    {{ texto_limpo(coalesce_por_nome(colunas_de, ["identificacao__situacao"])) }}
    as situacao,
    {{ texto_limpo(coalesce_por_nome(colunas_de, ["identificacao__complemento"])) }}
    as complemento,
    {{ texto_limpo(coalesce_por_nome(colunas_de, ["lista"])) }} as lista,
    {{ texto_limpo("ementa") }} as ementa,
    {{ texto_limpo("observacao") }} as observacao,
    {{ bronze_timestamptz(coalesce_por_nome(colunas_de, ["dataatualizacao"])) }}
    as data_atualizacao,
    tipo_listagem,
    ano_listagem,
    _arquivo,
    buscado_em,
    run_id
from candidatos
where _ordem = 1

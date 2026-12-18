-- Silver eixo3 — legislacao_planilha.
-- Origem: bronze_legislacao_planilha, cópia fiel de
-- seeds.eixo3_legislacao_planilha, onde tudo chega como text
-- (eixo3_planilhas_dag, ADR 0012).
-- Uma linha por norma da planilha e versão. Tipa as 8 colunas de classificação
-- que a carga exige (cliente_eixo3_planilhas.LEGISLACAO): só o ano vira número,
-- e as outras ficam texto, como a equipe escreve. As demais colunas da aba ficam
-- na bronze até a planilha real passar pela DAG; se a legislação vem desta
-- planilha ou de coletores é a #313.
select
    {{ bronze_texto("esfera") }} as esfera,
    {{ bronze_texto("uf") }} as uf,
    {{ bronze_inteiro("ano") }} as ano,
    {{ bronze_texto("tipo_norma") }} as tipo_norma,
    {{ bronze_texto("situacao") }} as situacao,
    {{ bronze_texto("ato_proprio_do_tema") }} as ato_proprio_do_tema,
    {{ bronze_texto("categorias_ementa") }} as categorias_ementa,
    {{ bronze_texto("comunidades_tradicionais") }} as comunidades_tradicionais,
    {{ bronze_inteiro("linha") }} as linha,
    {{ bronze_data("versao") }} as versao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from {{ ref("bronze_legislacao_planilha") }}

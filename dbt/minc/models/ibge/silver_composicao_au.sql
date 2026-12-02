-- Silver ibge — composicao_au.
-- Origem: bronze_composicao_au, cópia fiel de seeds.ibge_composicao_au, onde tudo
-- chega como text da carga de fonte estática (ibge_territorial_dag, ADR 0012).
-- Tipar é o trabalho desta camada.
--
-- Uma linha por município em cada subcategoria de aglomeração urbana. Os
-- códigos de recorte, categoria e subcategoria têm zero à esquerda e ficam
-- texto. leg vira legislacao e data vira data_legislacao, que vem como
-- dd.mm.aaaa.
--
-- Fica só a publicação mais recente: a silver descreve o recorte vigente, e as
-- publicações anteriores continuam na bronze, com versao. Não é deduplicação:
-- recarregar a mesma versão já substitui as linhas no seeds (DELETE e COPY na
-- mesma transação, ADR 0012). A versão é o ano da publicação (AAAA), então o
-- max do texto é a mais recente. O tipo vem do
-- padrão medido no dado em 30/11/2026, exigindo 100% dos valores preenchidos
-- casando.
--
-- Toda coluna tipada passa pelo texto_limpo antes do cast: as macros bronze_*
-- só aparam o espaço comum, e um U+00A0 nas pontas viraria nulo sem aviso.
with
    bronze as (select * from {{ ref("bronze_composicao_au") }}),

    ultima as (select max(versao) as versao from bronze)

select
    {{ texto_limpo("grande_regiao") }} as grande_regiao,
    {{ bronze_inteiro(texto_limpo("cod_uf"), "bigint") }} as cod_uf,
    {{ texto_limpo("sigla_uf") }} as sigla_uf,
    {{ texto_limpo("cod_recau") }} as cod_recau,
    {{ texto_limpo("nome_recau") }} as nome_recau,
    {{ texto_limpo("label_recau") }} as label_recau,
    {{ texto_limpo("cod_catau") }} as cod_catau,
    {{ texto_limpo("nome_catau") }} as nome_catau,
    {{ texto_limpo("label_catau") }} as label_catau,
    {{ texto_limpo("cod_subcatau") }} as cod_subcatau,
    {{ texto_limpo("nome_subcatau") }} as nome_subcatau,
    {{ texto_limpo("label_subcatau") }} as label_subcatau,
    {{ bronze_inteiro(texto_limpo("cod_mun"), "bigint") }} as cod_mun,
    {{ texto_limpo("nome_mun") }} as nome_mun,
    {{ texto_limpo("leg") }} as legislacao,
    {{ data_texto("replace(" ~ texto_limpo("data") ~ ", '.', '/')") }} as data_legislacao,
    {{ bronze_inteiro("versao") }} as versao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze
where versao = (select u.versao from ultima as u)

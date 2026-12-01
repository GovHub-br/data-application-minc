-- Silver ibge — composicao_rm.
-- Origem: bronze_composicao_rm, cópia fiel de seeds.ibge_composicao_rm, onde tudo
-- chega como text da carga de fonte estática (ibge_territorial_dag, ADR 0012).
-- Tipar é o trabalho desta camada.
--
-- Uma linha por município em cada subcategoria de recorte metropolitano:
-- o mesmo município aparece em mais de um recorte, e às vezes duas vezes
-- no mesmo. Os códigos de recorte, categoria e subcategoria têm zero à
-- esquerda e ficam texto. leg vira legislacao e data vira
-- data_legislacao, que vem como dd.mm.aaaa.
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
    bronze as (select * from {{ ref("bronze_composicao_rm") }}),

    ultima as (select max(versao) as versao from bronze)

select
    {{ texto_limpo("grande_regiao") }} as grande_regiao,
    {{ bronze_inteiro(texto_limpo("cod_uf"), "bigint") }} as cod_uf,
    {{ texto_limpo("sigla_uf") }} as sigla_uf,
    {{ texto_limpo("cod_recmetropol") }} as cod_recmetropol,
    {{ texto_limpo("nome_recmetropol") }} as nome_recmetropol,
    {{ texto_limpo("label_recmetropol") }} as label_recmetropol,
    {{ texto_limpo("cod_catmetropol") }} as cod_catmetropol,
    {{ texto_limpo("nome_catmetropol") }} as nome_catmetropol,
    {{ texto_limpo("label_catmetropol") }} as label_catmetropol,
    {{ texto_limpo("cod_subcatmetropol") }} as cod_subcatmetropol,
    {{ texto_limpo("nome_subcatmetropol") }} as nome_subcatmetropol,
    {{ texto_limpo("label_subcatmetropol") }} as label_subcatmetropol,
    {{ bronze_inteiro(texto_limpo("cod_mun"), "bigint") }} as cod_mun,
    {{ texto_limpo("nome_mun") }} as nome_mun,
    {{ texto_limpo("leg") }} as legislacao,
    {{ data_texto("replace(" ~ texto_limpo("data") ~ ", '.', '/')") }} as data_legislacao,
    {{ bronze_inteiro("versao") }} as versao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze
where versao = (select u.versao from ultima as u)

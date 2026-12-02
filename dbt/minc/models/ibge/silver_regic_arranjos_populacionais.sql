-- Silver ibge — regic_arranjos_populacionais.
-- Origem: bronze_regic_arranjos_populacionais, cópia fiel de
-- seeds.ibge_regic_arranjos_populacionais, onde tudo
-- chega como text da carga de fonte estática (ibge_territorial_dag, ADR 0012).
-- Tipar é o trabalho desta camada.
--
-- Uma linha por município integrante de arranjo populacional, e não por
-- arranjo: o arranjo se repete em cada município dele.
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
    bronze as (select * from {{ ref("bronze_regic_arranjos_populacionais") }}),

    ultima as (select max(versao) as versao from bronze)

select
    {{ bronze_inteiro(texto_limpo("codmun"), "bigint") }} as codmun,
    {{ texto_limpo("nome_do_municipio") }} as nome_do_municipio,
    {{ bronze_inteiro(texto_limpo("codigo_do_ap"), "bigint") }} as codigo_do_ap,
    {{ texto_limpo("nome_do_arranjo_populacional") }} as nome_do_arranjo_populacional,
    {{ texto_limpo("tipo_de_arranjo_populacional") }} as tipo_de_arranjo_populacional,
    {{ bronze_inteiro("versao") }} as versao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze
where versao = (select u.versao from ultima as u)

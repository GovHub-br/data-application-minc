-- Silver ibge — areas_territoriais_mun.
-- Origem: bronze_areas_territoriais_mun, cópia fiel de
-- seeds.ibge_areas_territoriais_mun, onde tudo
-- chega como text da carga de fonte estática (ibge_territorial_dag, ADR 0012).
-- Tipar é o trabalho desta camada.
--
-- Uma linha por município, mais as duas áreas operacionais das lagoas do
-- RS (4300001 e 4300002), que não são município e ficam: tirá-las é
-- decisão de quem conta municípios.
--
-- A coluna da planilha leva o ano (ar_mun_2025); a silver a chama de area_km2, que o
-- ano já está em versao. Na planilha de 2026 a coluna de origem muda de nome e
-- este modelo tem de ler a nova, mas quem consome area_km2 não muda.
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
    bronze as (select * from {{ ref("bronze_areas_territoriais_mun") }}),

    ultima as (select max(versao) as versao from bronze)

select
    {{ bronze_inteiro(texto_limpo("cd_uf"), "bigint") }} as cd_uf,
    {{ texto_limpo("nm_uf") }} as nm_uf,
    {{ texto_limpo("nm_uf_sigla") }} as nm_uf_sigla,
    {{ bronze_inteiro(texto_limpo("cd_mun"), "bigint") }} as cd_mun,
    {{ texto_limpo("nm_mun") }} as nm_mun,
    {{ bronze_numerico(texto_limpo("ar_mun_2025")) }} as area_km2,
    {{ bronze_inteiro("versao") }} as versao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze
where versao = (select u.versao from ultima as u)

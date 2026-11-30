-- Silver ibge — areas_territoriais_uf.
-- Origem: bronze_areas_territoriais_uf, cópia fiel de seeds.ibge_areas_territoriais_uf,
-- onde tudo
-- chega como text da carga de fonte estática (ibge_territorial_dag, ADR 0012).
-- Tipar é o trabalho desta camada.
--
-- Uma linha por UF.
--
-- Fica só a versão mais recente da planilha: a mesma publicação carregada de
-- novo é repetição da extração (ADR 0015, decisão 3). A versão é o ano da
-- publicação (AAAA), então o max do texto é a mais recente. O tipo vem do
-- padrão medido no dado em 30/11/2026, exigindo 100% dos valores preenchidos
-- casando.
--
-- Toda coluna tipada passa pelo texto_limpo antes do cast: as macros bronze_*
-- só aparam o espaço comum, e um U+00A0 nas pontas viraria nulo sem aviso.
with
    bronze as (select * from {{ ref("bronze_areas_territoriais_uf") }}),

    ultima as (select max(versao) as versao from bronze)

select
    {{ bronze_inteiro(texto_limpo("cd_uf"), "bigint") }} as cd_uf,
    {{ texto_limpo("nm_uf") }} as nm_uf,
    {{ texto_limpo("nm_uf_sigla") }} as nm_uf_sigla,
    {{ bronze_numerico(texto_limpo("ar_uf_2025")) }} as ar_uf_2025,
    {{ bronze_inteiro("versao") }} as versao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze
where versao = (select u.versao from ultima as u)

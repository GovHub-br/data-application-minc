-- Silver ibge — regic_hierarquia.
-- Origem: bronze_regic_hierarquia, cópia fiel de seeds.ibge_regic_hierarquia, onde tudo
-- chega como text da carga de fonte estática (ibge_territorial_dag, ADR 0012).
-- Tipar é o trabalho desta camada.
--
-- Uma linha por município da REGIC (os instalados até 2018). hierarquia_3
-- fica texto: mistura o nível ('2A') com observações.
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
    bronze as (select * from {{ ref("bronze_regic_hierarquia") }}),

    ultima as (select max(versao) as versao from bronze)

select
    {{ bronze_inteiro(texto_limpo("coduf"), "bigint") }} as coduf,
    {{ texto_limpo("siguf") }} as siguf,
    {{ texto_limpo("uf") }} as uf,
    {{ texto_limpo("grande_regiao") }} as grande_regiao,
    {{ bronze_inteiro(texto_limpo("codmun"), "bigint") }} as codmun,
    {{ texto_limpo("municipio") }} as municipio,
    {{ texto_limpo("categoria") }} as categoria,
    {{ bronze_inteiro(texto_limpo("codap"), "bigint") }} as codap,
    {{ texto_limpo("arranjo_populacional") }} as arranjo_populacional,
    {{ bronze_inteiro(texto_limpo("codcid"), "bigint") }} as codcid,
    {{ texto_limpo("hierarquia") }} as hierarquia,
    {{ texto_limpo("hierarquia_2") }} as hierarquia_2,
    {{ texto_limpo("hierarquia_3") }} as hierarquia_3,
    {{ texto_limpo("hierarquia_grupo") }} as hierarquia_grupo,
    {{ bronze_inteiro(texto_limpo("multiplas_subordinacoes")) }}
    as multiplas_subordinacoes,
    {{ texto_limpo("regiao_de_influencia_vinculacao_imediata_consolidada") }}
    as regiao_de_influencia_vinculacao_imediata_consolidada,
    {{ texto_limpo("regiao_de_influencia_1") }} as regiao_de_influencia_1,
    {{ texto_limpo("regiao_de_influencia_2") }} as regiao_de_influencia_2,
    {{ texto_limpo("regiao_de_influencia_3") }} as regiao_de_influencia_3,
    {{ texto_limpo("regiao_de_influencia_4") }} as regiao_de_influencia_4,
    {{ bronze_inteiro("versao") }} as versao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze
where versao = (select u.versao from ultima as u)

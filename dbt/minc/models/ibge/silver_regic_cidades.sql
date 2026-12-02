-- Silver ibge — regic_cidades.
-- Origem: bronze_regic_cidades, cópia fiel de seeds.ibge_regic_cidades, onde tudo
-- chega como text da carga de fonte estática (ibge_territorial_dag, ADR 0012).
-- Tipar é o trabalho desta camada.
--
-- Uma linha por cidade da REGIC: um município isolado ou um arranjo
-- populacional inteiro, identificado pelo município principal. As
-- variáveis mantêm os nomes do IBGE (var01 a var102), descritas no
-- schema_territorial.yml a partir do dicionário da planilha. Inteiras
-- viram bigint (o PIB passa de 2^31); com ponto decimal, numeric; as
-- que misturam códigos e texto ficam texto.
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
    bronze as (select * from {{ ref("bronze_regic_cidades") }}),

    ultima as (select max(versao) as versao from bronze)

select
    {{ bronze_inteiro(texto_limpo("cod_uf"), "bigint") }} as cod_uf,
    {{ texto_limpo("uf") }} as uf,
    {{ bronze_inteiro(texto_limpo("cod_cidade"), "bigint") }} as cod_cidade,
    {{ texto_limpo("nome_cidade") }} as nome_cidade,
    {{ bronze_inteiro(texto_limpo("var01"), "bigint") }} as var01,
    {{ bronze_numerico(texto_limpo("var02")) }} as var02,
    {{ bronze_inteiro(texto_limpo("var03"), "bigint") }} as var03,
    {{ bronze_inteiro(texto_limpo("var04"), "bigint") }} as var04,
    {{ bronze_inteiro(texto_limpo("var05"), "bigint") }} as var05,
    {{ bronze_inteiro(texto_limpo("var06"), "bigint") }} as var06,
    {{ bronze_inteiro(texto_limpo("var07"), "bigint") }} as var07,
    {{ bronze_inteiro(texto_limpo("var08"), "bigint") }} as var08,
    {{ texto_limpo("var09") }} as var09,
    {{ texto_limpo("var10") }} as var10,
    {{ texto_limpo("var11") }} as var11,
    {{ texto_limpo("var12") }} as var12,
    {{ bronze_inteiro(texto_limpo("var13"), "bigint") }} as var13,
    {{ texto_limpo("var14") }} as var14,
    {{ texto_limpo("var15") }} as var15,
    {{ texto_limpo("var16") }} as var16,
    {{ texto_limpo("var17") }} as var17,
    {{ bronze_inteiro(texto_limpo("var18"), "bigint") }} as var18,
    {{ bronze_numerico(texto_limpo("var19")) }} as var19,
    {{ bronze_numerico(texto_limpo("var20")) }} as var20,
    {{ bronze_numerico(texto_limpo("var21")) }} as var21,
    {{ texto_limpo("var22") }} as var22,
    {{ bronze_inteiro(texto_limpo("var23"), "bigint") }} as var23,
    {{ bronze_inteiro(texto_limpo("var24"), "bigint") }} as var24,
    {{ bronze_inteiro(texto_limpo("var25"), "bigint") }} as var25,
    {{ bronze_inteiro(texto_limpo("var26"), "bigint") }} as var26,
    {{ bronze_inteiro(texto_limpo("var27"), "bigint") }} as var27,
    {{ texto_limpo("var28") }} as var28,
    {{ bronze_inteiro(texto_limpo("var29"), "bigint") }} as var29,
    {{ bronze_inteiro(texto_limpo("var30"), "bigint") }} as var30,
    {{ bronze_inteiro(texto_limpo("var31"), "bigint") }} as var31,
    {{ bronze_inteiro(texto_limpo("var32"), "bigint") }} as var32,
    {{ bronze_inteiro(texto_limpo("var33"), "bigint") }} as var33,
    {{ bronze_inteiro(texto_limpo("var34"), "bigint") }} as var34,
    {{ bronze_inteiro(texto_limpo("var35"), "bigint") }} as var35,
    {{ bronze_inteiro(texto_limpo("var36"), "bigint") }} as var36,
    {{ bronze_inteiro(texto_limpo("var37"), "bigint") }} as var37,
    {{ bronze_inteiro(texto_limpo("var38"), "bigint") }} as var38,
    {{ bronze_inteiro(texto_limpo("var39"), "bigint") }} as var39,
    {{ bronze_inteiro(texto_limpo("var40"), "bigint") }} as var40,
    {{ bronze_inteiro(texto_limpo("var41"), "bigint") }} as var41,
    {{ bronze_inteiro(texto_limpo("var42"), "bigint") }} as var42,
    {{ bronze_inteiro(texto_limpo("var43"), "bigint") }} as var43,
    {{ bronze_inteiro(texto_limpo("var44"), "bigint") }} as var44,
    {{ bronze_inteiro(texto_limpo("var45"), "bigint") }} as var45,
    {{ bronze_inteiro(texto_limpo("var46"), "bigint") }} as var46,
    {{ bronze_inteiro(texto_limpo("var47"), "bigint") }} as var47,
    {{ bronze_inteiro(texto_limpo("var48"), "bigint") }} as var48,
    {{ bronze_inteiro(texto_limpo("var49"), "bigint") }} as var49,
    {{ bronze_inteiro(texto_limpo("var50"), "bigint") }} as var50,
    {{ bronze_inteiro(texto_limpo("var51"), "bigint") }} as var51,
    {{ bronze_inteiro(texto_limpo("var52"), "bigint") }} as var52,
    {{ bronze_inteiro(texto_limpo("var53"), "bigint") }} as var53,
    {{ bronze_inteiro(texto_limpo("var54"), "bigint") }} as var54,
    {{ texto_limpo("var55") }} as var55,
    {{ bronze_numerico(texto_limpo("var56")) }} as var56,
    {{ bronze_numerico(texto_limpo("var57")) }} as var57,
    {{ bronze_numerico(texto_limpo("var58")) }} as var58,
    {{ bronze_numerico(texto_limpo("var59")) }} as var59,
    {{ bronze_numerico(texto_limpo("var60")) }} as var60,
    {{ bronze_numerico(texto_limpo("var61")) }} as var61,
    {{ bronze_numerico(texto_limpo("var62")) }} as var62,
    {{ bronze_numerico(texto_limpo("var63")) }} as var63,
    {{ bronze_numerico(texto_limpo("var64")) }} as var64,
    {{ bronze_numerico(texto_limpo("var65")) }} as var65,
    {{ bronze_numerico(texto_limpo("var66")) }} as var66,
    {{ bronze_numerico(texto_limpo("var67")) }} as var67,
    {{ bronze_numerico(texto_limpo("var68")) }} as var68,
    {{ bronze_numerico(texto_limpo("var69")) }} as var69,
    {{ bronze_numerico(texto_limpo("var70")) }} as var70,
    {{ bronze_numerico(texto_limpo("var71")) }} as var71,
    {{ bronze_numerico(texto_limpo("var72")) }} as var72,
    {{ bronze_numerico(texto_limpo("var73")) }} as var73,
    {{ bronze_numerico(texto_limpo("var74")) }} as var74,
    {{ bronze_numerico(texto_limpo("var75")) }} as var75,
    {{ bronze_numerico(texto_limpo("var76")) }} as var76,
    {{ bronze_inteiro(texto_limpo("var77"), "bigint") }} as var77,
    {{ texto_limpo("var78") }} as var78,
    {{ bronze_inteiro(texto_limpo("var79"), "bigint") }} as var79,
    {{ bronze_numerico(texto_limpo("var80")) }} as var80,
    {{ bronze_inteiro(texto_limpo("var81"), "bigint") }} as var81,
    {{ bronze_numerico(texto_limpo("var82")) }} as var82,
    {{ bronze_numerico(texto_limpo("var83")) }} as var83,
    {{ bronze_inteiro(texto_limpo("var84"), "bigint") }} as var84,
    {{ bronze_inteiro(texto_limpo("var85"), "bigint") }} as var85,
    {{ bronze_inteiro(texto_limpo("var86"), "bigint") }} as var86,
    {{ bronze_inteiro(texto_limpo("var87"), "bigint") }} as var87,
    {{ bronze_inteiro(texto_limpo("var88"), "bigint") }} as var88,
    {{ bronze_inteiro(texto_limpo("var89"), "bigint") }} as var89,
    {{ bronze_inteiro(texto_limpo("var90"), "bigint") }} as var90,
    {{ bronze_inteiro(texto_limpo("var91"), "bigint") }} as var91,
    {{ bronze_inteiro(texto_limpo("var92"), "bigint") }} as var92,
    {{ bronze_inteiro(texto_limpo("var93"), "bigint") }} as var93,
    {{ bronze_inteiro(texto_limpo("var94"), "bigint") }} as var94,
    {{ bronze_numerico(texto_limpo("var95")) }} as var95,
    {{ bronze_inteiro(texto_limpo("var96"), "bigint") }} as var96,
    {{ bronze_numerico(texto_limpo("var97")) }} as var97,
    {{ bronze_inteiro(texto_limpo("var98"), "bigint") }} as var98,
    {{ bronze_numerico(texto_limpo("var99")) }} as var99,
    {{ bronze_numerico(texto_limpo("var100")) }} as var100,
    {{ bronze_numerico(texto_limpo("var101")) }} as var101,
    {{ bronze_numerico(texto_limpo("var102")) }} as var102,
    {{ bronze_inteiro("versao") }} as versao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze
where versao = (select u.versao from ultima as u)

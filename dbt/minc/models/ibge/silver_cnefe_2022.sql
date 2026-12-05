-- Silver ibge — cnefe_2022.
-- Origem: bronze_cnefe_2022, cópia fiel de seeds.ibge_cnefe_2022, onde tudo chega
-- como text da carga de fonte estática (ibge_cnefe_2022_dag, ADR 0012). Tipar é o
-- trabalho desta camada.
--
-- Uma linha por endereço numa espécie, e não por estabelecimento: o mesmo
-- cod_unico_endereco aparece duas vezes quando no endereço há uma escola e um
-- estabelecimento de outra finalidade, e a chave é o par (cod_unico_endereco,
-- cod_especie), conferida no teste cnefe_2022_endereco_especie_unico. O CNEFE é
-- um retrato do Censo 2022 e não tem versão: a DAG substitui cada UF inteira, e
-- não há repetição de extração a deduplicar.
--
-- Os tipos vêm do padrão medido em Roraima (15 municípios, 29.189 endereços), em
-- 01/12/2026, exigindo 100% dos valores preenchidos casando, e do dicionário do
-- IBGE: códigos inteiros, latitude e longitude decimais com ponto. O CEP e o
-- setor ficam texto: o CEP tem zero à esquerda fora do Norte, e o setor de 2022
-- tem 16 caracteres, com o 'P' de setor provisório no fim. O município passa
-- pela codigo_municipio_ibge, como na silver da Palmares, para sair no mesmo
-- tipo das outras fontes.
--
-- Endereço sem número vem como num_endereco '0' e dsc_modificador 'SN' (10.174
-- dos 29.189 em Roraima): o zero vira nulo (ADR 0010, regra 1) e o 'SN' fica,
-- porque é a informação de que o endereço não tem número.
--
-- Os nomes de estabelecimento são o que o recenseador escreveu, sem acento e sem
-- padronização: achar os equipamentos culturais entre eles é regra do Eixo 5 e
-- fica para a intermediate ou a gold.
with bronze as (select * from {{ ref("bronze_cnefe_2022") }})

select
    {{ bronze_inteiro(texto_limpo("cod_unico_endereco"), "bigint") }}
    as cod_unico_endereco,
    {{ bronze_inteiro(texto_limpo("cod_especie"), "smallint") }} as cod_especie,
    {{ bronze_inteiro(texto_limpo("cod_uf"), "smallint") }} as cod_uf,
    {{ texto_limpo("uf") }} as uf,
    {{ codigo_municipio_ibge(texto_limpo("cod_municipio")) }} as cod_municipio,
    {{ texto_limpo("cod_setor") }} as cod_setor,
    {{ texto_limpo("cep") }} as cep,
    {{ texto_limpo("dsc_localidade") }} as dsc_localidade,
    {{ texto_limpo("nom_tipo_seglogr") }} as nom_tipo_seglogr,
    {{ texto_limpo("nom_titulo_seglogr") }} as nom_titulo_seglogr,
    {{ texto_limpo("nom_seglogr") }} as nom_seglogr,
    case
        when
            {{ texto_limpo("num_endereco") }} = '0'
            and {{ texto_limpo("dsc_modificador") }} = 'SN'
        then null
        else {{ bronze_inteiro(texto_limpo("num_endereco")) }}
    end as num_endereco,
    {{ texto_limpo("dsc_modificador") }} as dsc_modificador,
    case
        when {{ texto_limpo("latitude") }} ~ '^-?[0-9]+(\.[0-9]+)?$'
        then {{ texto_limpo("latitude") }}::numeric
    end as latitude,
    case
        when {{ texto_limpo("longitude") }} ~ '^-?[0-9]+(\.[0-9]+)?$'
        then {{ texto_limpo("longitude") }}::numeric
    end as longitude,
    {{ bronze_inteiro(texto_limpo("nv_geo_coord"), "smallint") }} as nv_geo_coord,
    {{ texto_limpo("dsc_estabelecimento") }} as dsc_estabelecimento,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

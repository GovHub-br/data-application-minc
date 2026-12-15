-- Silver dados_cultura — snbp_bibliotecas.
-- Origem: bronze_snbp_bibliotecas, cópia fiel de seeds.dados_cultura_snbp_bibliotecas,
-- onde tudo chega como text da carga de fonte estática (dados_cultura_dag, ADR 0012).
-- Uma linha por biblioteca e versão do arquivo publicado. Qual versão vale e a
-- contagem por município são regra da gold.
--
-- 7 das 10 colunas de dado: ficam de fora endereço, bairro e CEP
-- (cliente_dados_cultura.DADOS_SENSIVEIS). Os nomes de município e de biblioteca
-- saem aparados e com o espaço repetido reduzido a um (na versão de 03/07/2026,
-- 119 nomes de biblioteca tinham espaço sobrando), porque compõem a chave: o
-- cadastro não tem identificador próprio. A UF vem por extenso e ganha a sigla
-- por um de-para fixo das 27 UFs. O código IBGE do município não sai daqui:
-- casar o nome com a tabela do IBGE cruza duas fontes, e isso é Intermediate
-- (ADR 0010, regra transversal 2).
{%- set nome_limpo -%}
    regexp_replace(replace({col}, chr(160), ' '), '\s+', ' ', 'g')
{%- endset %}

with
    bronze as (select * from {{ ref("bronze_snbp_bibliotecas") }}),

    limpo as (
        select
            {{ bronze_texto("regiao") }} as regiao,
            {{ texto_limpo("uf") }} as uf,
            {{ texto_limpo(nome_limpo.replace("{col}", "nome_municipio")) }}
            as nome_municipio,
            {{ texto_limpo("vinculo") }} as vinculo,
            {{ texto_limpo("tipo_biblioteca") }} as tipo_biblioteca,
            {{ texto_limpo(nome_limpo.replace("{col}", "nome_da_biblioteca")) }}
            as nome_da_biblioteca,
            {{ bronze_data("versao") }} as versao,
            {{ bronze_texto("dt_ingest") }} as dt_ingest
        from bronze
    )

select
    regiao,
    uf,
    case
        {{ sem_acento("uf") }}
        when 'acre'
        then 'AC'
        when 'alagoas'
        then 'AL'
        when 'amapa'
        then 'AP'
        when 'amazonas'
        then 'AM'
        when 'bahia'
        then 'BA'
        when 'ceara'
        then 'CE'
        when 'distrito federal'
        then 'DF'
        when 'espirito santo'
        then 'ES'
        when 'goias'
        then 'GO'
        when 'maranhao'
        then 'MA'
        when 'mato grosso'
        then 'MT'
        when 'mato grosso do sul'
        then 'MS'
        when 'minas gerais'
        then 'MG'
        when 'para'
        then 'PA'
        when 'paraiba'
        then 'PB'
        when 'parana'
        then 'PR'
        when 'pernambuco'
        then 'PE'
        when 'piaui'
        then 'PI'
        when 'rio de janeiro'
        then 'RJ'
        when 'rio grande do norte'
        then 'RN'
        when 'rio grande do sul'
        then 'RS'
        when 'rondonia'
        then 'RO'
        when 'roraima'
        then 'RR'
        when 'santa catarina'
        then 'SC'
        when 'sao paulo'
        then 'SP'
        when 'sergipe'
        then 'SE'
        when 'tocantins'
        then 'TO'
    end as sigla_uf,
    nome_municipio,
    vinculo,
    tipo_biblioteca,
    nome_da_biblioteca,
    versao,
    dt_ingest
from limpo

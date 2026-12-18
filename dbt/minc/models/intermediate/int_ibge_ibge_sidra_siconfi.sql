-- Intermediate — a dimensão de município (ADR 0010, regra 6: dimensão comum é da
-- Intermediate). É o único lugar que diz de que UF e região é um município.
--
-- Cruza três fontes pelo código IBGE de 7 dígitos e não decide nada:
-- • ibge: a lista oficial (silver_areas_territoriais_mun), com o nome do município
-- e o código, a sigla e o nome da UF. As duas áreas das lagoas do RS não são
-- município e ficam fora, pela macro municipios_ibge;
-- • ibge_sidra: a população residente do Censo 2022 (silver_resultados, agregado
-- 4709, variável 93, nível N6);
-- • siconfi: se é capital (silver_entes, esfera 'M', que inclui Brasília).
--
-- A região sai do primeiro dígito do código, que no IBGE é a grande região.
-- raiz_6_digitos é o código sem o verificador, para a fonte que só traz 6.
--
-- O que a fonte não tem fica nulo: a população de Boa Esperança do Norte (MT),
-- instalado depois do Censo, e a capital de Fernando de Noronha (PE), distrito
-- estadual que não está no SICONFI. O porte é regra e fica na Gold
-- (macro eixo1_porte_pnas).
--
-- Difere da int_ibge_sidra_siconfi na base: aquela parte dos entes do SICONFI e
-- traz a população que eles informam; esta parte da lista do IBGE.
-- GRÃO: uma linha por município (cod_ibge).
with
    -- A lista sem as lagoas do RS.
    oficial as (select * from {{ municipios_ibge() }}),

    municipio as (
        select area.cd_mun, area.nm_mun, area.cd_uf, area.nm_uf_sigla, area.nm_uf
        from {{ ref("silver_areas_territoriais_mun") }} as area
        inner join oficial on area.cd_mun = oficial.cd_mun
    ),

    censo_2022 as (
        select localidade_id as cod_ibge, valor::bigint as populacao_censo_2022
        from {{ ref("silver_resultados") }}
        where
            agregado_id = 4709 and variavel_id = 93 and nivel = 'N6' and periodo = '2022'
    ),

    ente as (select cod_ibge, capital from {{ ref("silver_entes") }} where esfera = 'M')

select
    municipio.cd_mun as cod_ibge,
    municipio.nm_mun as municipio,
    municipio.nm_uf_sigla as sigla_uf,
    municipio.nm_uf as nome_uf,
    ente.capital,
    censo_2022.populacao_censo_2022,
    municipio.cd_uf::text as cod_uf,
    left(municipio.cd_mun::text, 6) as raiz_6_digitos,
    case
        left(municipio.cd_mun::text, 1)
        when '1'
        then 'Norte'
        when '2'
        then 'Nordeste'
        when '3'
        then 'Sudeste'
        when '4'
        then 'Sul'
        when '5'
        then 'Centro-Oeste'
    end as regiao
from municipio
left join censo_2022 on municipio.cd_mun = censo_2022.cod_ibge
left join ente on municipio.cd_mun = ente.cod_ibge

-- O código de município das silvers territoriais do IBGE tem 7 dígitos (issue
-- #216). Falha com qualquer código fora de 1000000..9999999, em qualquer das
-- colunas de município das seis tabelas que as têm.
with
    codigos as (
        select 'silver_areas_territoriais_mun.cd_mun' as coluna, cd_mun as cod
        from {{ ref("silver_areas_territoriais_mun") }}
        union all
        select 'silver_regic_hierarquia.codmun' as coluna, codmun as cod
        from {{ ref("silver_regic_hierarquia") }}
        union all
        select 'silver_regic_hierarquia.codcid' as coluna, codcid as cod
        from {{ ref("silver_regic_hierarquia") }}
        union all
        select 'silver_regic_cidades.cod_cidade' as coluna, cod_cidade as cod
        from {{ ref("silver_regic_cidades") }}
        union all
        select 'silver_regic_arranjos_populacionais.codmun' as coluna, codmun as cod
        from {{ ref("silver_regic_arranjos_populacionais") }}
        union all
        select 'silver_composicao_rm.cod_mun' as coluna, cod_mun as cod
        from {{ ref("silver_composicao_rm") }}
        union all
        select 'silver_composicao_au.cod_mun' as coluna, cod_mun as cod
        from {{ ref("silver_composicao_au") }}
    )

select coluna, cod
from codigos
where cod not between 1000000 and 9999999

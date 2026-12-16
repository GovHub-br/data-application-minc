-- A soma de eixo5_pontos_cultura_uf, com a linha sem UF, é o total de pontos de
-- int_cultura_viva_ibge_mapas: nenhum ponto some na contagem por UF.
select
    (select sum(quantidade) from {{ ref("eixo5_pontos_cultura_uf") }}) as na_gold,
    (select count(*) from {{ ref("int_cultura_viva_ibge_mapas") }}) as na_intermediate
where
    (select sum(quantidade) from {{ ref("eixo5_pontos_cultura_uf") }})
    <> (select count(*) from {{ ref("int_cultura_viva_ibge_mapas") }})

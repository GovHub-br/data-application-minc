-- A macro codigo_municipio_ibge, aplicada aos 6 primeiros dígitos de cada
-- município das áreas territoriais 2025, devolve o código completo. Prova o
-- algoritmo do verificador e as nove exceções contra todos os municípios do
-- cadastro, e não só contra os casos do test_codigo_municipio_ibge_macro. As
-- duas lagoas do RS ficam de fora: dividem o prefixo 430000 e não são município.
select cd_mun, {{ codigo_municipio_ibge("left(cd_mun::text, 6)") }} as calculado
from {{ ref("silver_areas_territoriais_mun") }}
where
    cd_mun not in (4300001, 4300002)
    and {{ codigo_municipio_ibge("left(cd_mun::text, 6)") }} is distinct from cd_mun

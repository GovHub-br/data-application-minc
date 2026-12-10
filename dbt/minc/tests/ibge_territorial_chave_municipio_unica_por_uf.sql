-- A UF mais o nome normalizado pela macro chave_municipio é única entre os
-- municípios das áreas territoriais, sem as duas lagoas do RS. int_ancine_ibge e
-- int_ibge_ibram casam por essa chave com left join: chave repetida faria uma
-- sala ou um museu virar duas linhas, com dois códigos. Em 10/12/2026, 5.571
-- municípios e 5.571 chaves. A chave vazia também acusa: seria um município que
-- não pode ser casado por nome.
with
    chave as (
        select
            upper(nm_uf_sigla) as uf_chave, {{ chave_municipio("nm_mun") }} as nome_chave
        from {{ ref("silver_areas_territoriais_mun") }}
        where cd_mun not in (4300001, 4300002)
    )

select uf_chave, nome_chave, count(*) as municipios
from chave
group by uf_chave, nome_chave
having count(*) > 1 or nome_chave = ''

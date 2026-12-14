-- A UF mais o nome normalizado pela macro chave_municipio é única entre os
-- municípios da macro municipios_ibge (áreas territoriais sem as duas lagoas do
-- RS). As intermediárias que casam nome de município com o IBGE (#296) usam
-- essa chave com left join: chave repetida faria uma linha da fonte virar duas,
-- com dois códigos. Em 10/12/2026, 5.571 municípios e 5.571 chaves. A chave
-- vazia também acusa: seria um município que não pode ser casado por nome.
with municipio as (select * from {{ municipios_ibge() }})

select uf_chave, nome_chave, count(*) as municipios
from municipio
group by uf_chave, nome_chave
having count(*) > 1 or nome_chave = ''

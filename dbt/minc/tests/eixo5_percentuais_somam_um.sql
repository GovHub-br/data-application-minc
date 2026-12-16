-- O percentual das três golds do Eixo 5 (5.10, 5.11 e 5.20) soma 1. Na 5.20, a
-- linha dos pontos sem UF fica fora do percentual. Devolve a gold que não soma.
select 'eixo5_bibliotecas_uf' as gold, sum(percentual) as soma
from {{ ref("eixo5_bibliotecas_uf") }}
having abs(sum(percentual) - 1) > 1e-9
union all
select 'eixo5_bibliotecas_tipo' as gold, sum(percentual) as soma
from {{ ref("eixo5_bibliotecas_tipo") }}
having abs(sum(percentual) - 1) > 1e-9
union all
select 'eixo5_pontos_cultura_uf' as gold, sum(percentual) as soma
from {{ ref("eixo5_pontos_cultura_uf") }}
having abs(sum(percentual) - 1) > 1e-9

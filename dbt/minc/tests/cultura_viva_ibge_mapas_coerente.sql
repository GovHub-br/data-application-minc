-- origem_municipio, cod_municipio e nome_ajustado contam a mesma história:
-- 'sem_municipio' se e só se não há código, e nome ajustado só quando o
-- município veio de um endereço. Uma linha aqui quer dizer que uma dessas
-- colunas mudou de regra sem as outras.
select id
from {{ ref("int_cultura_viva_ibge_mapas") }}
where
    (origem_municipio = 'sem_municipio') <> (cod_municipio is null)
    or (nome_ajustado and origem_municipio not in ('endereco_cadastro', 'endereco_api'))

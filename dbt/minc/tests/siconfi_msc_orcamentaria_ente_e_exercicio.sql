-- Todo item de silver_msc_orcamentaria tem ente (cod_ibge) e exercício. Um
-- teste só para as duas colunas, no lugar de um not_null para cada: a silver é
-- view sobre ~170 milhões de itens, e cada teste recalcula a view inteira.
-- Devolve os itens sem um dos dois.
select _pagina_id, _item, cod_ibge, exercicio
from {{ ref("silver_msc_orcamentaria") }}
where cod_ibge is null or exercicio is null

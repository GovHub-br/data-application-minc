-- Cada listagem que está na silver_legislacao_lista tem nela exatamente as linhas
-- que a carga registrou em arquivos (linhas) e os documentos que a API devolveu
-- (itens_na_origem). Linha a menos é a deduplicação perdendo norma; a mais é
-- repetição da extração que passou. Devolve as listagens que não batem.
with
    na_silver as (
        select _arquivo, count(*) as linhas_na_silver
        from {{ ref("silver_legislacao_lista") }}
        group by _arquivo
    )

select a.arquivo, na_silver.linhas_na_silver, a.linhas, a.itens_na_origem
from na_silver
inner join {{ ref("silver_senado_arquivos") }} as a on na_silver._arquivo = a.arquivo
where
    na_silver.linhas_na_silver is distinct from a.linhas
    or na_silver.linhas_na_silver is distinct from a.itens_na_origem

-- Cada listagem que está na silver_legislacao_lista tem nela as linhas que a carga
-- registrou em arquivos (linhas) e os documentos que a API devolveu
-- (itens_na_origem), descontadas as normas que a silver deixou numa listagem mais
-- recente. Uma norma em duas listagens (data de assinatura corrigida, ver o
-- modelo) fica só na de buscado_em mais recente, e a outra listagem perde essa
-- linha sem que nada tenha se perdido: ela é contada em normas_em_outra. Linha a
-- menos que sobra é a deduplicação perdendo norma; a mais é repetição da
-- extração que passou. Devolve as listagens que não batem.
with
    na_silver as (
        select _arquivo, count(*) as linhas_na_silver
        from {{ ref("silver_legislacao_lista") }}
        group by _arquivo
    ),

    em_outra as (
        select b._arquivo, count(distinct b._item) as normas_em_outra
        from {{ ref("bronze_legislacao_lista") }} as b
        inner join na_silver on b._arquivo = na_silver._arquivo
        inner join
            {{ ref("silver_legislacao_lista") }} as s
            on {{ bronze_inteiro(texto_limpo("b.id"), "bigint") }} = s.id
            and b._arquivo <> s._arquivo
        group by b._arquivo
    )

select
    a.arquivo,
    na_silver.linhas_na_silver,
    a.linhas,
    a.itens_na_origem,
    coalesce(em_outra.normas_em_outra, 0) as normas_em_outra
from na_silver
inner join {{ ref("silver_senado_arquivos") }} as a on na_silver._arquivo = a.arquivo
left join em_outra on na_silver._arquivo = em_outra._arquivo
where
    na_silver.linhas_na_silver
    + coalesce(em_outra.normas_em_outra, 0)
    is distinct from a.linhas
    or na_silver.linhas_na_silver
    + coalesce(em_outra.normas_em_outra, 0)
    is distinct from a.itens_na_origem

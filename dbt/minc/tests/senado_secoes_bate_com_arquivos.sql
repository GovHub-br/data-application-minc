-- Cada detalhe que vale na silver_legislacao_detalhe tem na
-- silver_legislacao_detalhe_secoes exatamente as linhas de seção que a carga
-- registrou em arquivos (linhas_secoes). Devolve os detalhes que não batem.
with
    secoes as (
        select _arquivo, count(*) as secoes_na_silver
        from {{ ref("silver_legislacao_detalhe_secoes") }}
        group by _arquivo
    )

select
    d._arquivo, a.linhas_secoes, coalesce(secoes.secoes_na_silver, 0) as secoes_na_silver
from {{ ref("silver_legislacao_detalhe") }} as d
inner join {{ ref("silver_senado_arquivos") }} as a on d._arquivo = a.arquivo
left join secoes on d._arquivo = secoes._arquivo
where coalesce(secoes.secoes_na_silver, 0) is distinct from a.linhas_secoes

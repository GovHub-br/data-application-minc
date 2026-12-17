-- Gold do Eixo 5, frente bibliotecas: bibliotecas do SNBP por UF (gráfico 5.10).
-- Conta só a versão mais recente do cadastro: a silver guarda uma linha por
-- biblioteca e versão, e somar as versões contaria a mesma biblioteca duas vezes.
-- O percentual é sobre o total de bibliotecas dessa versão.
with
    biblioteca as (
        select *
        from {{ ref("silver_snbp_bibliotecas") }}
        where
            versao = (select max(s.versao) from {{ ref("silver_snbp_bibliotecas") }} as s)
    ),

    contagem as (
        select sigla_uf as uf, versao, count(*) as quantidade
        from biblioteca
        group by sigla_uf, versao
    )

select uf, quantidade, versao, quantidade::numeric / sum(quantidade) over () as percentual
from contagem

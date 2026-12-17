-- Gold do Eixo 5, frente bibliotecas: bibliotecas do SNBP por tipo, pública ou
-- comunitária (gráfico 5.11). Mesma regra de versão de eixo5_bibliotecas_uf: só a
-- versão mais recente do cadastro. O percentual é sobre o total dessa versão.
with
    biblioteca as (
        select *
        from {{ ref("silver_snbp_bibliotecas") }}
        where
            versao = (select max(s.versao) from {{ ref("silver_snbp_bibliotecas") }} as s)
    ),

    contagem as (
        select tipo_biblioteca, versao, count(*) as quantidade
        from biblioteca
        group by tipo_biblioteca, versao
    )

select
    tipo_biblioteca,
    quantidade,
    versao,
    quantidade::numeric / sum(quantidade) over () as percentual
from contagem

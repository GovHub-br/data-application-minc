-- Gold do Eixo 5, frente pontos de cultura: Pontos de Cultura por UF (gráfico 5.20).
-- Um ponto é um agente com o selo de Ponto de Cultura no Mapa da Cultura (todos
-- os de int_cultura_viva_ibge_mapas). A base não separa ponto de pontão: os dois
-- contam juntos, como no script do capítulo (05_processamento_pncv.R).
--
-- A UF é a do município resolvido na Intermediate, de qualquer origem (geo,
-- endereço do cadastro ou da API). O ponto sem município sai numa linha com uf
-- nula, para a conferência ver quantos ficaram de fora, e não entra no
-- percentual, que é sobre o total com UF.
with
    contagem as (
        select sigla_uf as uf, count(*) as quantidade
        from {{ ref("int_cultura_viva_ibge_mapas") }}
        group by sigla_uf
    )

select
    uf,
    quantidade,
    case
        when uf is not null
        then quantidade::numeric / sum(quantidade) filter (where uf is not null) over ()
    end as percentual
from contagem

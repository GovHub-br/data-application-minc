-- Toda a despesa e todo o repasse aderido têm de chegar à
-- eixo1_recursos_proprios_ente_ano. A gold monta o universo a partir dos
-- entes do SICONFI e junta a despesa e o repasse pelo cod_ibge e exercício:
-- um ente ou um exercício fora do universo some sem erro. Este teste falha
-- se a soma da gold ficar diferente da origem (diferença acima de R$ 1).
with

    origem as (
        select
            (
                select sum(valor_nominal)
                from {{ ref("eixo1_orcamento_empenho_cultura") }}
                where cod_ibge is not null
            ) as despesa,
            (
                select sum(valor_plano)
                from {{ ref("eixo1_recursos_proprios_plano_acao") }}
                where conta_como_adesao
            ) as repasse
    ),

    gold as (
        select
            sum(despesa_total_nominal) as despesa,
            sum(repasse_pnab_bruto + repasse_lpg) as repasse
        from {{ ref("eixo1_recursos_proprios_ente_ano") }}
    )

select
    o.despesa as despesa_origem,
    g.despesa as despesa_gold,
    o.repasse as repasse_origem,
    g.repasse as repasse_gold
from origem as o
cross join gold as g
where
    abs(coalesce(o.despesa, 0) - coalesce(g.despesa, 0)) > 1
    or abs(coalesce(o.repasse, 0) - coalesce(g.repasse, 0)) > 1

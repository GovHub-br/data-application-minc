-- Gold do Eixo 1, frente orçamento, esfera federal: o gasto federal direto em
-- cultura como fração da Receita Corrente Líquida da União, por exercício
-- (gráfico VI do gasto_federal.R, grafico_impacto_rcl).
--
-- NUMERADOR: o empenhado nominal da gold-base
-- eixo1_orcamento_federal_empenho_cultura no exercício, o siop_direto do R,
-- MENOS a Lei Aldir Blanc 1. A LPG de 2022 fica em 2022; a Figura 3, que a
-- leva para 2023, é eixo1_orcamento_federal_rcl_lpg_2023.
--
-- SEM A LAB 1: os R$ 3 bilhões da Lei Aldir Blanc de 2020 foram recurso
-- emergencial, de uma ação orçamentária de enfrentamento da pandemia, e a
-- publicação do Cultura em Números 2026 (Eixo 1, pág. 33) não os conta na
-- participação da cultura no orçamento federal: dá 0,19% em 2020. A LAB 1
-- continua no investimento federal por fonte (Figura 1,
-- eixo1_orcamento_federal_origem_direto).
--
-- DENOMINADOR: a RCL da União de eixo1_orcamento_federal_rcl_uniao.
--
-- DIFERENTE DO R: o R tira os exercícios sem RCL; aqui eles ficam, com a RCL e
-- a participação nulas (ADR 0010, regra 1), e quem consome corta. E o R soma a
-- LAB 1 ao numerador (0,65% em 2020); aqui ela sai, como na publicação.
-- GRÃO: uma linha por exercício da gold-base.
with

    gasto as (
        select
            ano,
            coalesce(
                sum(empenhado) filter (where categoria_origem <> 'Lei Aldir Blanc (LAB)'),
                0
            ) as valor_empenhado
        from {{ ref("eixo1_orcamento_federal_empenho_cultura") }}
        group by ano
    )

select
    g.ano,
    g.valor_empenhado,
    r.rcl,
    r.fonte_rcl,
    case when r.rcl > 0 then g.valor_empenhado / r.rcl end as participacao_rcl
from gasto as g
left join {{ ref("eixo1_orcamento_federal_rcl_uniao") }} as r on g.ano = r.ano

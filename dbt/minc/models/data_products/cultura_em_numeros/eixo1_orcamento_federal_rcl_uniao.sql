-- Gold-base do Eixo 1, frente orçamento, esfera federal: a Receita Corrente
-- Líquida da União por ano, em reais, com a fonte de cada ano. É o denominador
-- das golds federais que medem o gasto em cultura como fração da RCL; elas
-- leem daqui, e não das silvers, para que a escolha de fonte por ano fique num
-- lugar só.
--
-- Cada fonte é um ramo do union, com o seu intervalo de anos. A var
-- eixo1_orcamento_federal_rcl_siconfi_desde (2018) é a fronteira: antes dela,
-- o Tesouro Transparente; dela em diante, o RREO do SICONFI. O teste unique em
-- ano acusa se os dois ramos se sobrepuserem.
--
-- TESOURO TRANSPARENTE (2000 a 2017): "Limites da LRF para a União: Dívida
-- Consolidada Líquida", do RGF. Só o 3º quadrimestre, que acumula os 12 meses
-- do ano, e em reais (o Tesouro publica em milhares). O conjunto vai só até o
-- 2º quadrimestre de 2018, então 2018 não tem ano fechado aqui. É a RCL com que
-- o R chegou à Figura 3 de 2003 a 2017 (a planilha RCL_2011_2025 que o
-- gasto_federal.R lê começa em 2011).
--
-- SICONFI (2018 em diante): RREO da União (esfera 'U'), 6º bimestre, Anexo 03,
-- conta RREO3ReceitaCorrenteLiquida, coluna 'TOTAL (ÚLTIMOS 12 MESES)', da
-- silver_rreo, já em reais. É o mesmo recorte da RCL de estados e municípios
-- (eixo1_orcamento_estadual_rcl, eixo1_orcamento_municipal_rcl), com a esfera
-- da União no lugar do código IBGE.
with

    tesouro as (
        select
            ano,
            periodo as periodo_fonte,
            'tesouro_transparente' as fonte_rcl,
            receita_corrente_liquida_mil * 1000 as rcl
        from {{ ref("silver_lrf_uniao_dcl") }}
        where
            quadrimestre = 3
            and ano < {{ var("eixo1_orcamento_federal_rcl_siconfi_desde", 2018) }}
    ),

    siconfi as (
        select
            exercicio as ano,
            valor as rcl,
            'siconfi_rreo' as fonte_rcl,
            cast(exercicio as text) || ' - RREO, 6º bimestre' as periodo_fonte
        from {{ ref("silver_rreo") }}
        where
            esfera = 'U'
            and demonstrativo = 'RREO'
            and periodo = 6
            and anexo = 'RREO-Anexo 03'
            and cod_conta = 'RREO3ReceitaCorrenteLiquida'
            and coluna = 'TOTAL (ÚLTIMOS 12 MESES)'
            and exercicio >= {{ var("eixo1_orcamento_federal_rcl_siconfi_desde", 2018) }}
    )

select ano, periodo_fonte, fonte_rcl, rcl
from tesouro
union all
select ano, periodo_fonte, fonte_rcl, rcl
from siconfi

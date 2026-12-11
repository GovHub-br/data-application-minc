-- Gold de consumo — o painel de recursos próprios, por ente e ano: a despesa
-- em cultura (função 13) em peças, o que veio da União e o esforço próprio,
-- em reais nominais e de 2024. Insumo para o painel que simula a contrapartida
-- da PNAB (Lei 14.399/2022, art. 6º, § 4º): o esforço próprio é a despesa em
-- cultura menos o que veio da União.
--
-- Só combina. As regras estão nas gold-bases do mesmo produto (ADR 0015,
-- decisão 4):
-- • eixo1_orcamento_empenho_cultura: o que é despesa em cultura e a origem de
-- cada real (próprio, emenda, LAB 1, LPG, PNAB), com o valor em reais de
-- 2024;
-- • eixo1_proprios_recebido_uniao: o que é recebido da União (ordem bancária
-- do FNC nas contas de LAB 1, LPG e PNAB).
--
-- UNIVERSO: todos os estados, o DF e os municípios de silver_entes, em todos
-- os anos de 2023 a 2025, com despesa ou não. Sem despesa ou sem recebido,
-- o valor é 0 (não nulo), para o painel somar e contar. O DF é um ente só
-- (53): a LAB 1 que a gold-base do empenho grava como Brasília (5300108)
-- volta para o 53, e Brasília não tem linha própria.
--
-- AS PEÇAS DA DESPESA somam despesa_total (teste
-- eixo1_proprios_pecas_somam_despesa): proprio_fonte, emenda, lab1_gasto,
-- lpg_gasto e pnab_gasto, pela origem da gold-base do empenho.
--
-- O ESFORÇO PRÓPRIO, em quatro versões, para o painel escolher:
-- • esforco_gasto = despesa_total − lab1_gasto − lpg_gasto − pnab_gasto;
-- • esforco_gasto_sem_emenda = esforco_gasto − emenda;
-- • esforco_recebido = despesa_total − recebido_total (LAB 1 + LPG + PNAB
-- recebidos no ano). Pode ser negativo: o dinheiro entra num ano e é gasto em
-- outro;
-- • esforco_recebido_sem_emenda = esforco_recebido − emenda.
--
-- VALOR REAL: a despesa vem em reais de 2024 da gold-base do empenho
-- (var eixo1_orcamento_ano_base_ipca). O recebido é levado à mesma base pelo
-- fator_ipca do exercício que a gold-base usa.
--
-- RECEBIDO COM LACUNA: em 01/12/2026, cinco estados (RN, PE, MG, SC e MS)
-- receberam o Ciclo 2 da PNAB em out/2025, segundo o Painel PNAB SEFIC, mas o
-- repasse não está no extrato do BB Ágil. Aqui aparecem com 0 até a extração
-- ser corrigida.
--
-- ENTREGOU_RREO: o ente tem a RCL no Anexo 03 do RREO do 6º bimestre do ano
-- (RREO completo ou simplificado), o mesmo recorte da
-- eixo1_orcamento_municipal_rcl. Indica que o ente prestou contas no ano.
--
-- ATRIBUTOS: população do Censo 2022 (no estado e no DF, a soma dos seus
-- municípios) e porte pelas faixas da PNAS, só nos municípios.
--
-- GRÃO: uma linha por (cod_ibge, exercicio).
with
    ente as (
        select cod_ibge, ente, sigla_uf, esfera, regiao
        from {{ ref("silver_entes") }}
        where esfera in ('E', 'D', 'M') and cod_ibge <> 5300108
    ),

    ano as (select generate_series(2023, 2025) as exercicio),

    populacao_municipio as (
        select cod_ibge, sigla_uf, populacao_censo_2022
        from {{ ref("int_ibge_sidra_siconfi") }}
    ),

    populacao_uf as (
        select sigla_uf, sum(populacao_censo_2022) as populacao_censo_2022
        from populacao_municipio
        group by sigla_uf
    ),

    despesa as (
        select
            case when cod_ibge = 5300108 then 53 else cod_ibge end as cod_ibge,
            exercicio,
            sum(valor_nominal) as despesa_total_nominal,
            sum(valor_nominal) filter (where origem = 'proprio') as proprio_fonte_nominal,
            sum(valor_nominal) filter (where origem = 'emenda') as emenda_nominal,
            sum(valor_nominal) filter (where origem = 'lab') as lab1_gasto_nominal,
            sum(valor_nominal) filter (where origem = 'lpg') as lpg_gasto_nominal,
            sum(valor_nominal) filter (where origem = 'pnab') as pnab_gasto_nominal,
            sum(valor_real) as despesa_total_real,
            sum(valor_real) filter (where origem = 'proprio') as proprio_fonte_real,
            sum(valor_real) filter (where origem = 'emenda') as emenda_real,
            sum(valor_real) filter (where origem = 'lab') as lab1_gasto_real,
            sum(valor_real) filter (where origem = 'lpg') as lpg_gasto_real,
            sum(valor_real) filter (where origem = 'pnab') as pnab_gasto_real
        from {{ ref("eixo1_orcamento_empenho_cultura") }}
        where exercicio between 2023 and 2025
        group by 1, 2
    ),

    -- O fator do IPCA de cada exercício é o mesmo em toda linha da gold-base
    -- do empenho; o max só tira um por ano.
    fator_ipca as (
        select exercicio, max(fator_ipca) as fator_ipca
        from {{ ref("eixo1_orcamento_empenho_cultura") }}
        where exercicio between 2023 and 2025
        group by exercicio
    ),

    recebido as (
        select
            cod_ibge,
            ano as exercicio,
            sum(valor_recebido) as recebido_total,
            sum(valor_recebido) filter (where politica = 'lab1') as recebido_lab1,
            sum(valor_recebido) filter (where politica = 'lpg') as recebido_lpg,
            sum(valor_recebido) filter (
                where politica in ('pnab_ciclo_1', 'pnab_ciclo_2_repasse_1')
            ) as recebido_pnab
        from {{ ref("eixo1_proprios_recebido_uniao") }}
        where ano between 2023 and 2025
        group by 1, 2
    ),

    rreo as (
        select distinct cod_ibge, exercicio
        from {{ ref("silver_rreo") }}
        where
            demonstrativo in ('RREO', 'RREO Simplificado')
            and periodo = 6
            and anexo = 'RREO-Anexo 03'
            and cod_conta = 'RREO3ReceitaCorrenteLiquida'
            and coluna = 'TOTAL (ÚLTIMOS 12 MESES)'
            and exercicio between 2023 and 2025
    ),

    base as (
        select
            e.cod_ibge,
            a.exercicio,
            e.ente,
            e.sigla_uf as uf,
            {{ siconfi_regiao_por_extenso("e.regiao") }} as regiao,
            e.esfera,
            case
                when e.esfera = 'M'
                then pm.populacao_censo_2022
                else pu.populacao_censo_2022
            end as populacao_censo_2022,
            coalesce(d.despesa_total_nominal, 0) as despesa_total_nominal,
            coalesce(d.proprio_fonte_nominal, 0) as proprio_fonte_nominal,
            coalesce(d.emenda_nominal, 0) as emenda_nominal,
            coalesce(d.lab1_gasto_nominal, 0) as lab1_gasto_nominal,
            coalesce(d.lpg_gasto_nominal, 0) as lpg_gasto_nominal,
            coalesce(d.pnab_gasto_nominal, 0) as pnab_gasto_nominal,
            coalesce(d.despesa_total_real, 0) as despesa_total_real,
            coalesce(d.proprio_fonte_real, 0) as proprio_fonte_real,
            coalesce(d.emenda_real, 0) as emenda_real,
            coalesce(d.lab1_gasto_real, 0) as lab1_gasto_real,
            coalesce(d.lpg_gasto_real, 0) as lpg_gasto_real,
            coalesce(d.pnab_gasto_real, 0) as pnab_gasto_real,
            coalesce(r.recebido_total, 0) as recebido_total_nominal,
            coalesce(r.recebido_lab1, 0) as recebido_lab1_nominal,
            coalesce(r.recebido_lpg, 0) as recebido_lpg_nominal,
            coalesce(r.recebido_pnab, 0) as recebido_pnab_nominal,
            coalesce(r.recebido_total, 0) * f.fator_ipca as recebido_total_real,
            coalesce(r.recebido_lab1, 0) * f.fator_ipca as recebido_lab1_real,
            coalesce(r.recebido_lpg, 0) * f.fator_ipca as recebido_lpg_real,
            coalesce(r.recebido_pnab, 0) * f.fator_ipca as recebido_pnab_real,
            rr.cod_ibge is not null as entregou_rreo
        from ente as e
        cross join ano as a
        left join populacao_municipio as pm on e.cod_ibge = pm.cod_ibge
        left join populacao_uf as pu on e.sigla_uf = pu.sigla_uf
        left join despesa as d on e.cod_ibge = d.cod_ibge and a.exercicio = d.exercicio
        left join recebido as r on e.cod_ibge = r.cod_ibge and a.exercicio = r.exercicio
        left join fator_ipca as f on a.exercicio = f.exercicio
        left join rreo as rr on e.cod_ibge = rr.cod_ibge and a.exercicio = rr.exercicio
    )

select
    cod_ibge,
    exercicio,
    ente,
    uf,
    regiao,
    esfera,
    populacao_censo_2022,
    case
        when esfera = 'M' then {{ eixo1_porte_pnas("populacao_censo_2022") }}
    end as porte,
    despesa_total_nominal > 0 as tem_despesa,
    entregou_rreo,
    -- reais nominais
    despesa_total_nominal,
    proprio_fonte_nominal,
    emenda_nominal,
    lab1_gasto_nominal,
    lpg_gasto_nominal,
    pnab_gasto_nominal,
    recebido_total_nominal,
    recebido_lab1_nominal,
    recebido_lpg_nominal,
    recebido_pnab_nominal,
    despesa_total_nominal
    - lab1_gasto_nominal
    - lpg_gasto_nominal
    - pnab_gasto_nominal as esforco_gasto_nominal,
    despesa_total_nominal
    - lab1_gasto_nominal
    - lpg_gasto_nominal
    - pnab_gasto_nominal
    - emenda_nominal as esforco_gasto_sem_emenda_nominal,
    despesa_total_nominal - recebido_total_nominal as esforco_recebido_nominal,
    despesa_total_nominal
    - recebido_total_nominal
    - emenda_nominal as esforco_recebido_sem_emenda_nominal,
    -- reais de 2024 (IPCA)
    despesa_total_real,
    proprio_fonte_real,
    emenda_real,
    lab1_gasto_real,
    lpg_gasto_real,
    pnab_gasto_real,
    recebido_total_real,
    recebido_lab1_real,
    recebido_lpg_real,
    recebido_pnab_real,
    despesa_total_real
    - lab1_gasto_real
    - lpg_gasto_real
    - pnab_gasto_real as esforco_gasto_real,
    despesa_total_real
    - lab1_gasto_real
    - lpg_gasto_real
    - pnab_gasto_real
    - emenda_real as esforco_gasto_sem_emenda_real,
    despesa_total_real - recebido_total_real as esforco_recebido_real,
    despesa_total_real
    - recebido_total_real
    - emenda_real as esforco_recebido_sem_emenda_real
from base

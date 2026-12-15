-- Gold do Eixo 1, frente recursos próprios (insumo para a SEFIC, issue #308):
-- por ente e exercício, a despesa em cultura por origem do recurso e o
-- repasse federal da PNAB e da LPG, lado a lado. É insumo: o cálculo de
-- "recursos próprios", médias e indicadores ficam com quem analisa.
--
-- UNIVERSO: todo ente, em todo exercício da gold-base do orçamento, com ou
-- sem despesa e repasse (valor 0 quando não há):
-- • municípios: int_ibge_sidra_siconfi (os municípios do SICONFI, Brasília
-- incluída, 5300108);
-- • estados e DF: silver_entes, esfera 'E' e 'D'.
-- O DF aparece duas vezes, separado: DF estado (53), com o empenho da MSC e
-- os planos dos programas estaduais; DF município (Brasília, 5300108), com a
-- LAB 1 municipal do DF e os planos do DF nos programas municipais.
--
-- DESPESA: eixo1_orcamento_empenho_cultura (função 13 e a LAB), uma coluna
-- por origem, em reais correntes (_nominal) e do ano-base do IPCA (_real).
-- A origem 'proprio' é a fonte do recurso na MSC (o que não é repasse nem
-- emenda), não o cálculo de recursos próprios. Empenho sem cod_ibge na
-- gold-base não entra.
--
-- REPASSE: os planos com conta_como_adesao de
-- eixo1_recursos_proprios_plano_acao, somados por ente no exercício
-- atribuído (Ciclo 1 em 2024, Ciclo 2 em 2025, LPG em 2023).
--
-- POPULAÇÃO: Censo 2022. No estado, a soma dos municípios da UF (no DF,
-- Brasília), como na análise em Python. Porte só no município (faixas da
-- PNAS).
-- GRÃO: uma linha por (cod_ibge, exercicio).
with

    municipios as (
        select
            'municipal' as esfera_eixo1,
            cod_ibge,
            ente,
            sigla_uf as uf,
            regiao,
            populacao_censo_2022
        from {{ ref("int_ibge_sidra_siconfi") }}
    ),

    populacao_uf as (
        select uf, sum(populacao_censo_2022) as populacao_censo_2022
        from municipios
        group by uf
    ),

    estados as (
        select
            'estadual' as esfera_eixo1,
            e.cod_ibge,
            e.ente,
            e.sigla_uf as uf,
            e.regiao,
            p.populacao_censo_2022
        from {{ ref("silver_entes") }} as e
        left join populacao_uf as p on e.sigla_uf = p.uf
        where e.esfera in ('E', 'D')
    ),

    entes as (
        select *
        from municipios
        union all
        select *
        from estados
    ),

    exercicios as (
        select distinct exercicio from {{ ref("eixo1_orcamento_empenho_cultura") }}
    ),

    despesa as (
        select
            cod_ibge,
            exercicio,
            sum(valor_nominal) filter (where origem = 'proprio') as proprio_nominal,
            sum(valor_nominal) filter (where origem = 'emenda') as emenda_nominal,
            sum(valor_nominal) filter (where origem = 'lab') as lab_nominal,
            sum(valor_nominal) filter (where origem = 'lpg') as lpg_nominal,
            sum(valor_nominal) filter (where origem = 'pnab') as pnab_nominal,
            sum(valor_nominal) as total_nominal,
            sum(valor_real) filter (where origem = 'proprio') as proprio_real,
            sum(valor_real) filter (where origem = 'emenda') as emenda_real,
            sum(valor_real) filter (where origem = 'lab') as lab_real,
            sum(valor_real) filter (where origem = 'lpg') as lpg_real,
            sum(valor_real) filter (where origem = 'pnab') as pnab_real,
            sum(valor_real) as total_real
        from {{ ref("eixo1_orcamento_empenho_cultura") }}
        where cod_ibge is not null
        group by cod_ibge, exercicio
    ),

    repasse as (
        select
            cod_ibge,
            exercicio_atribuido as exercicio,
            sum(valor_plano) filter (where politica like 'PNAB%') as pnab_bruto,
            sum(valor_plano_anualizado) filter (
                where politica like 'PNAB%'
            ) as pnab_anualizado,
            sum(valor_plano) filter (where politica = 'LPG') as lpg
        from {{ ref("eixo1_recursos_proprios_plano_acao") }}
        where conta_como_adesao
        group by cod_ibge, exercicio_atribuido
    )

select
    e.esfera_eixo1,
    e.cod_ibge,
    e.ente,
    e.uf,
    {{ siconfi_regiao_por_extenso("e.regiao") }} as regiao,
    x.exercicio,
    e.populacao_censo_2022,
    case
        when e.esfera_eixo1 = 'municipal'
        then {{ eixo1_porte_pnas("e.populacao_censo_2022") }}
    end as porte,
    coalesce(d.proprio_nominal, 0) as despesa_proprio_nominal,
    coalesce(d.emenda_nominal, 0) as despesa_emenda_nominal,
    coalesce(d.lab_nominal, 0) as despesa_lab_nominal,
    coalesce(d.lpg_nominal, 0) as despesa_lpg_nominal,
    coalesce(d.pnab_nominal, 0) as despesa_pnab_nominal,
    coalesce(d.total_nominal, 0) as despesa_total_nominal,
    coalesce(d.proprio_real, 0) as despesa_proprio_real,
    coalesce(d.emenda_real, 0) as despesa_emenda_real,
    coalesce(d.lab_real, 0) as despesa_lab_real,
    coalesce(d.lpg_real, 0) as despesa_lpg_real,
    coalesce(d.pnab_real, 0) as despesa_pnab_real,
    coalesce(d.total_real, 0) as despesa_total_real,
    coalesce(r.pnab_bruto, 0) as repasse_pnab_bruto,
    coalesce(r.pnab_anualizado, 0) as repasse_pnab_anualizado,
    coalesce(r.lpg, 0) as repasse_lpg
from entes as e
cross join exercicios as x
left join despesa as d on e.cod_ibge = d.cod_ibge and x.exercicio = d.exercicio
left join repasse as r on e.cod_ibge = r.cod_ibge and x.exercicio = r.exercicio

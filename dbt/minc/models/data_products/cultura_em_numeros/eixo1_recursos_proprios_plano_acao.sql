-- Gold do Eixo 1, frente recursos próprios (insumo para a SEFIC, issue #308):
-- os planos de ação da PNAB (Ciclos 1 e 2) e da LPG no Fundo a Fundo do
-- TransfereGov, um por linha, com TODAS as situações. Quem analisa escolhe o
-- critério de adesão; conta_como_adesao é o da análise de 2023 a 2025.
--
-- PROGRAMAS:
-- • PNAB Ciclo 1: 30882120230008 (estados), 30882120230009 e 30882120230010
-- (municípios, abaixo e a partir de R$ 360 mil);
-- • PNAB Ciclo 2: 30882120250005 (estados), 30882120250004 (municípios);
-- • LPG: 30882120230007 (estados), 30882120230006 (municípios).
--
-- ADESÃO: toda situação, exceto 'REJEITADO' e 'EM_ELABORACAO'. Assim o lake
-- reproduz a planilha de adesão da PNAB da análise em Python
-- (analise_proprios_pnab.py), em entes e em valor.
--
-- EXERCÍCIO ATRIBUÍDO: Ciclo 1 em 2024, Ciclo 2 em 2025, LPG em 2023, como
-- na análise (cada ciclo é o orçamento de um exercício).
--
-- VALOR ANUALIZADO: o plano do Ciclo 2 é plurianual. Cada plano do Ciclo 2 é
-- multiplicado pelo mesmo fator, que leva a soma dos planos aderidos do
-- ciclo ao total anual da var eixo1_recursos_proprios_pnab_ciclo2_total
-- (padrão R$ 3 bilhões). Fora do Ciclo 2 o fator é 1. O valor bruto fica ao
-- lado.
--
-- DF: a esfera vem do programa, não do ente. O plano do DF num programa
-- estadual é o DF estado (53); num programa municipal, onde o TransfereGov o
-- marca como 'ESTADO', é o DF município, Brasília (5300108), como a gold-base
-- do orçamento faz com a LAB 1 municipal do DF.
--
-- O VALOR: valor_total_plano_acao. Nos planos da PNAB o repasse é o total do
-- plano: os recursos próprios declarados vêm zerados.
-- GRÃO: uma linha por plano de ação (id_plano_acao).
with

    planos as (
        select
            id_plano_acao,
            codigo_programa,
            nome_programa,
            situacao_plano_acao,
            tipo_ente,
            cod_ibge as cod_ibge_transferegov,
            ente as ente_transferegov,
            sigla_uf,
            regiao,
            valor_total_plano_acao as valor_plano,
            case
                when codigo_programa in (30882120230008, 30882120230009, 30882120230010)
                then 'PNAB Ciclo 1'
                when codigo_programa in (30882120250004, 30882120250005)
                then 'PNAB Ciclo 2'
                when codigo_programa in (30882120230006, 30882120230007)
                then 'LPG'
            end as politica,
            case
                when codigo_programa in (30882120230008, 30882120250005, 30882120230007)
                then 'estadual'
                else 'municipal'
            end as esfera_eixo1,
            situacao_plano_acao not in ('REJEITADO', 'EM_ELABORACAO') as conta_como_adesao
        from {{ ref("int_siconfi_transferegov") }}
        where
            codigo_programa in (
                30882120230008,
                30882120230009,
                30882120230010,
                30882120250004,
                30882120250005,
                30882120230006,
                30882120230007
            )
    ),

    fator_ciclo2 as (
        select
            {{ var("eixo1_recursos_proprios_pnab_ciclo2_total", 3000000000) }}
            / nullif(sum(valor_plano), 0) as fator
        from planos
        where politica = 'PNAB Ciclo 2' and conta_como_adesao
    )

select
    p.id_plano_acao,
    p.politica,
    p.codigo_programa,
    p.nome_programa,
    p.esfera_eixo1,
    case
        when p.esfera_eixo1 = 'municipal' and p.cod_ibge_transferegov = 53
        then 5300108
        else p.cod_ibge_transferegov
    end as cod_ibge,
    case
        when p.esfera_eixo1 = 'municipal' and p.cod_ibge_transferegov = 53
        then 'Brasília'
        else p.ente_transferegov
    end as ente,
    p.sigla_uf as uf,
    {{ siconfi_regiao_por_extenso("p.regiao") }} as regiao,
    p.cod_ibge_transferegov,
    p.tipo_ente,
    case
        p.politica
        when 'PNAB Ciclo 1'
        then 2024
        when 'PNAB Ciclo 2'
        then 2025
        when 'LPG'
        then 2023
    end as exercicio_atribuido,
    p.situacao_plano_acao,
    p.conta_como_adesao,
    p.valor_plano,
    case when p.politica = 'PNAB Ciclo 2' then f.fator else 1 end as fator_anualizacao,
    p.valor_plano * case
        when p.politica = 'PNAB Ciclo 2' then f.fator else 1
    end as valor_plano_anualizado
from planos as p
cross join fator_ciclo2 as f

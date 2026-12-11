-- Gold-base — o que cada ente recebeu da União, por ano, nas contas das
-- políticas de transferência interfederativa da cultura (LAB 1, LPG e PNAB).
-- É a regra do "recebido" do painel de recursos próprios (ADR 0015, decisões
-- 3 e 4): as golds eixo1_proprios_* leem daqui.
--
-- Lê silver_extrato_bbagil, e não int_bacen_bbagil_siconfi: a regra precisa
-- de quem pagou (beneficiarydocumentid), e a intermediate não carrega as
-- colunas de contraparte. Daqui sai só o CNPJ do Fundo Nacional de Cultura,
-- como filtro; nenhuma coluna de contraparte vai para a saída.
--
-- O QUE É RECEBIDO DA UNIÃO: o lançamento que cumpre as três condições:
-- • crédito (creditdebitindicator 'C');
-- • descriptioncode 632, "Ordem Bancária" (OB);
-- • contraparte = Fundo Nacional de Cultura (CNPJ 37.930.861/0001-89, que o
-- extrato grava como '37930861000189').
-- Só a OB não basta: em toda conta de política há OB de crédito de outra
-- origem (em 01/12/2026, R$ 149 mi só nas contas estaduais do Ciclo 2 da
-- PNAB). Só o CNPJ também não basta: há débitos com o FNC como contraparte
-- ("Transferência enviada", 144). Com as três, o Ciclo 1 da PNAB dos estados
-- soma R$ 1.510.126.263,02, o mesmo "Total Recebido" do Painel PNAB.
-- Ficam fora, entre outros: aplicação e resgate, OB cancelada, TED devolvida
-- e "Transferência recebida" (870), que nas contas do Ciclo 2 é, em boa
-- parte, dinheiro vindo da conta do Ciclo 1 do mesmo ente.
--
-- QUAL POLÍTICA (pelo codigo_programa da conta):
-- • lab1: 30882120200001 (estados) e 30882120200002 (municípios). A reversão
-- dos estados (30882120200003) e a restituição dos municípios
-- (30882120210001) não são repasse da União e ficam fora;
-- • lpg: 30882120230007 (estados) e 30882120230006 (municípios);
-- • pnab_ciclo_1: 30882120230008 (estados), 30882120230010 (municípios a
-- partir de R$ 360 mil) e 30882120230009 (municípios abaixo de R$ 360 mil);
-- • pnab_ciclo_2_repasse_1: 30882120250005 (estados) e 30882120250004
-- (municípios). O Ciclo 2 é contado por repasse; quando houver o segundo,
-- a regra que separa um do outro entra aqui.
--
-- O ANO é o da data do lançamento (bookingdate, texto DD/MM/AAAA, pela macro
-- data_texto), de 2023 a 2026: o recebido de 2026 é o que o painel compara
-- com a média do esforço próprio de 2023 a 2025. O dinheiro de um ciclo não
-- entra num ano só (o Ciclo 1 chegou aos estados em 2023 e aos municípios em
-- 2023 e 2024; o Ciclo 2, aos estados em 2025 e aos municípios em 2026). A
-- extração do BB Ágil é contínua: o ano corrente muda a cada carga.
--
-- O DF fica com o código da conta (53), um ente só: na LPG e na PNAB, as
-- contas estadual e municipal do DF estão as duas com o 53.
--
-- GRÃO: uma linha por (cod_ibge, ano, politica) com recebido.
{% set cnpj_fnc = "37930861000189" %}

with
    repasse as (
        select
            cod_ibge,
            extract(year from {{ data_texto("bookingdate") }})::integer as ano,
            case
                when codigo_programa in (30882120200001, 30882120200002)
                then 'lab1'
                when codigo_programa in (30882120230006, 30882120230007)
                then 'lpg'
                when codigo_programa in (30882120230008, 30882120230009, 30882120230010)
                then 'pnab_ciclo_1'
                when codigo_programa in (30882120250004, 30882120250005)
                then 'pnab_ciclo_2_repasse_1'
            end as politica,
            value as valor
        from {{ ref("silver_extrato_bbagil") }}
        where
            creditdebitindicator = 'C'
            and descriptioncode = 632
            and beneficiarydocumentid = '{{ cnpj_fnc }}'
            and codigo_programa in (
                30882120200001,
                30882120200002,
                30882120230006,
                30882120230007,
                30882120230008,
                30882120230009,
                30882120230010,
                30882120250004,
                30882120250005
            )
    )

select cod_ibge, ano, politica, sum(valor) as valor_recebido, count(*) as ordens_bancarias
from repasse
where ano between 2023 and 2026
group by cod_ibge, ano, politica

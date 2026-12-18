-- Gold-base — o plano de ação da PNAB de cada ente, por ciclo: se aderiu e o
-- valor do plano. É a regra da PNAB do
-- painel de recursos próprios (ADR 0015, decisões 3 e 4): as golds
-- eixo1_proprios_* leem daqui.
--
-- Lê int_siconfi_transferegov, que traz todo plano de ação do Fundo a Fundo,
-- de todo programa e situação, com o ente do SICONFI. Aqui se decide:
--
-- QUAIS PROGRAMAS SÃO PNAB, E DE QUE CICLO (id_programa do TransfereGov):
-- • Ciclo 1: 60 (estados), 61 (municípios a partir de R$ 360 mil) e 62
-- (municípios abaixo de R$ 360 mil);
-- • Ciclo 2: 111 (estados) e 112 (municípios).
-- O DF recebe a cota estadual e a municipal com o próprio código (53): somar
-- por cod_ibge já põe a cota de Brasília no DF.
--
-- QUEM ADERIU: o ente com algum plano do ciclo em AUTORIZADO,
-- ADITIVACAO_SOLICITADA ou replanejamento (EM_REPLANEJAMENTO,
-- REPLANEJAMENTO_ENVIADO_PARA_ANALISE,
-- REPLANEJAMENTO_ENVIADO_PARA_CONSELHO_LOCAL). A aditivação e o
-- replanejamento são ajustes de um plano já aprovado. Em 30/11/2026 a regra
-- reproduz a Tabela de Adesão do Painel PNAB SEFIC: 27 UFs e 5.398 municípios
-- no Ciclo 1; 27 UFs e 5.568 municípios no Ciclo 2. EM_ELABORACAO,
-- ENVIADO_ANALISE*, EM_COMPLEMENTACAO e REJEITADO não contam. Limite: o
-- Painel exige também o Termo de Adesão assinado, que não está no lakehouse
-- (em 30/11/2026, um município do Ciclo 2 tem o plano autorizado e o termo só
-- enviado, e entra aqui como aderiu).
--
-- O VALOR: valor_total_plano_acao dos planos que contam como adesão, a mesma
-- coluna que o Painel PNAB SEFIC soma como "Valor do Plano". É o plano
-- autorizado, não o valor transferido: o transferido está em
-- eixo1_proprios_recebido_uniao.
--
-- CICLO 2 SEM ANUALIZAR: o plano do Ciclo 2 é plurianual e entra com o valor
-- inteiro. Levá-lo à base anual (para comparar com um ano de despesa) é
-- escolha do painel, não desta tabela.
--
-- GRÃO: uma linha por (cod_ibge, ciclo) do ente que tem algum plano num
-- programa da PNAB, tenha aderido ou não.
with
    plano_pnab as (
        select
            cod_ibge,
            ente,
            sigla_uf,
            esfera,
            regiao,
            valor_total_plano_acao,
            case
                when id_programa in (60, 61, 62)
                then 1
                when id_programa in (111, 112)
                then 2
            end as ciclo,
            situacao_plano_acao in (
                'AUTORIZADO',
                'ADITIVACAO_SOLICITADA',
                'EM_REPLANEJAMENTO',
                'REPLANEJAMENTO_ENVIADO_PARA_ANALISE',
                'REPLANEJAMENTO_ENVIADO_PARA_CONSELHO_LOCAL'
            ) as conta_como_adesao
        from {{ ref("int_siconfi_transferegov") }}
        where id_programa in (60, 61, 62, 111, 112)
    ),

    por_ente as (
        select
            cod_ibge,
            ente,
            sigla_uf,
            esfera,
            regiao,
            ciclo,
            bool_or(conta_como_adesao) as aderiu,
            count(*) as planos,
            count(*) filter (where conta_como_adesao) as planos_aderidos,
            sum(valor_total_plano_acao) filter (where conta_como_adesao) as valor_plano
        from plano_pnab
        group by cod_ibge, ente, sigla_uf, esfera, regiao, ciclo
    )

select
    cod_ibge,
    ente,
    sigla_uf as uf,
    esfera,
    regiao,
    ciclo,
    aderiu,
    planos,
    planos_aderidos,
    valor_plano
from por_ente

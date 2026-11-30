-- Bronze ibge — cópia fiel de seeds.ibge_regic_arranjos_populacionais, como a
-- ibge_territorial_dag grava a aba "Arranjos Populacionais" da REGIC 2018.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text. Quem tipa e fica
-- só com a versão mais recente é silver_regic_arranjos_populacionais.
select * from {{ source("ibge", "regic_arranjos_populacionais") }}  -- noqa: AM04

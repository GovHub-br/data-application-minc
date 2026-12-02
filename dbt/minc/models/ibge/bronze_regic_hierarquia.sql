-- Bronze ibge — cópia fiel de seeds.ibge_regic_hierarquia, como a
-- ibge_territorial_dag grava a aba "Hierarquia e região" da REGIC 2018.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text. Quem tipa e fica
-- só com a versão mais recente é silver_regic_hierarquia.
select * from {{ source("ibge", "regic_hierarquia") }}  -- noqa: AM04

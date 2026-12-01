-- Bronze ibge — cópia fiel de seeds.ibge_regic_cidades, como a
-- ibge_territorial_dag grava a aba "Base de dados por Cidades" da REGIC 2018.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text. Quem tipa e fica
-- só com a versão mais recente é silver_regic_cidades.
select * from {{ source("ibge", "regic_cidades") }}  -- noqa: AM04

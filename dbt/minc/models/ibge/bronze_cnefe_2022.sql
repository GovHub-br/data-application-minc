-- Bronze ibge — cópia fiel de seeds.ibge_cnefe_2022, como a ibge_cnefe_2022_dag
-- grava os endereços de estabelecimento de ensino (espécie 4) e de outras
-- finalidades (espécie 6) do CNEFE do Censo 2022, com as 16 colunas que o Eixo 5
-- lê. Sem cast, filtro nem join (ADR 0010): tudo continua text. Quem tipa é
-- silver_cnefe_2022.
select * from {{ source("ibge", "cnefe_2022") }}  -- noqa: AM04

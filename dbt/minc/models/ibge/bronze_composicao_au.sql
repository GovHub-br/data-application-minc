-- Bronze ibge — cópia fiel de seeds.ibge_composicao_au, como a
-- ibge_territorial_dag grava a aba "Composição - Aglomerações Urban" da composição dos
-- recortes metropolitanos 2025.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text. Quem tipa e fica
-- só com a versão mais recente é silver_composicao_au.
select * from {{ source("ibge", "composicao_au") }}  -- noqa: AM04

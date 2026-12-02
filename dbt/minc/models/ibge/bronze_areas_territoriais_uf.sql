-- Bronze ibge — cópia fiel de seeds.ibge_areas_territoriais_uf, como a
-- ibge_territorial_dag grava a aba "AR_BR_UF_2025" das áreas territoriais 2025.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text. Quem tipa e fica
-- só com a versão mais recente é silver_areas_territoriais_uf.
select * from {{ source("ibge", "areas_territoriais_uf") }}  -- noqa: AM04

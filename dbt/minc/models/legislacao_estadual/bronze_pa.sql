-- Bronze legislacao_estadual — cópia fiel de seeds.legislacao_estadual_pa, como a
-- legislacao_estadual_dag grava as normas do Banco de Leis da Assembleia do Pará.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text.
select * from {{ source("legislacao_estadual", "pa") }}  -- noqa: AM04

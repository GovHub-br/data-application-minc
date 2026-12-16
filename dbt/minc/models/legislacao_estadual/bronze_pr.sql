-- Bronze legislacao_estadual — cópia fiel de seeds.legislacao_estadual_pr, como a
-- legislacao_estadual_dag grava as normas da API da Assembleia do Paraná.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text.
select * from {{ source("legislacao_estadual", "pr") }}  -- noqa: AM04

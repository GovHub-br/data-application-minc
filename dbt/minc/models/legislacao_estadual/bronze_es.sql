-- Bronze legislacao_estadual — cópia fiel de seeds.legislacao_estadual_es, como a
-- legislacao_estadual_dag grava as normas da API da Assembleia do Espírito Santo.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text.
select * from {{ source("legislacao_estadual", "es") }}  -- noqa: AM04

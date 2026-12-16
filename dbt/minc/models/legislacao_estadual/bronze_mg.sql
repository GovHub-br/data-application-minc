-- Bronze legislacao_estadual — cópia fiel de seeds.legislacao_estadual_mg, como a
-- legislacao_estadual_dag grava as normas dos dados abertos da Assembleia de Minas
-- Gerais.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text.
select * from {{ source("legislacao_estadual", "mg") }}  -- noqa: AM04

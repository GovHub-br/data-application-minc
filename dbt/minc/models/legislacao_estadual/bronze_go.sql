-- Bronze legislacao_estadual — cópia fiel de seeds.legislacao_estadual_go, como a
-- legislacao_estadual_dag grava as normas do portal de legislação da Casa Civil de Goiás.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text.
select * from {{ source("legislacao_estadual", "go") }}  -- noqa: AM04

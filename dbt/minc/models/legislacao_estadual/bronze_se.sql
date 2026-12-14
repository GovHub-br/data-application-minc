-- Bronze legislacao_estadual — cópia fiel de seeds.legislacao_estadual_se, como a
-- legislacao_estadual_dag grava as normas do portal de legislação do governo de Sergipe.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text.
select * from {{ source("legislacao_estadual", "se") }}  -- noqa: AM04

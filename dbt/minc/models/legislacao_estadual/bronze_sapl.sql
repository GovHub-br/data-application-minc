-- Bronze legislacao_estadual — cópia fiel de seeds.legislacao_estadual_sapl, como a
-- legislacao_estadual_dag grava as normas do SAPL das assembleias de AL, AM, PB, PI,
-- RO, RR e TO.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text.
select * from {{ source("legislacao_estadual", "sapl") }}  -- noqa: AM04

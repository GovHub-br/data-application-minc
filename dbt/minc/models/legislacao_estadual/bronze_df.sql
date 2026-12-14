-- Bronze legislacao_estadual — cópia fiel de seeds.legislacao_estadual_df, como a
-- legislacao_estadual_dag grava as normas do PLE da Câmara Legislativa do Distrito
-- Federal.
-- Sem cast, filtro nem join (ADR 0010): tudo continua text.
select * from {{ source("legislacao_estadual", "df") }}  -- noqa: AM04

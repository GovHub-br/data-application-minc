-- Bronze eixo3 — cópia fiel de seeds.eixo3_premiacoes_valor, como a
-- eixo3_planilhas_dag grava a planilha de valor das premiações de culturas
-- populares (#304). Sem cast, filtro nem join (ADR 0010): tudo continua text,
-- com todas as versões da planilha.
select * from {{ source("eixo3", "premiacoes_valor") }}  -- noqa: AM04

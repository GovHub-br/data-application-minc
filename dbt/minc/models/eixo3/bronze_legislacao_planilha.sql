-- Bronze eixo3 — cópia fiel de seeds.eixo3_legislacao_planilha, como a
-- eixo3_planilhas_dag grava a planilha de legislação de culturas populares que a
-- equipe do Eixo 3 monta. Sem cast, filtro nem join (ADR 0010): tudo continua
-- text, com todas as versões e todas as colunas da aba, inclusive as que a carga
-- não confere.
select * from {{ source("eixo3", "legislacao_planilha") }}  -- noqa: AM04

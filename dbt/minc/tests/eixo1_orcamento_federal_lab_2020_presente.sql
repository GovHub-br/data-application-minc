-- A Lei Aldir Blanc 1 tem de existir na gold-base em 2020, com valor. A
-- eixo1_orcamento_federal_impacto_rcl tira a LAB 1 do numerador pelo rótulo
-- 'Lei Aldir Blanc (LAB)' da gold-base; se o rótulo mudar lá, o filtro deixa
-- de achar a LAB, os R$ 3 bilhões voltam ao numerador e a participação de 2020
-- sobe de 0,19% para 0,65% sem nenhum outro teste falhar. Este teste falha
-- nesse caso.
with

    lab as (
        select sum(empenhado) as empenhado
        from {{ ref("eixo1_orcamento_federal_empenho_cultura") }}
        where ano = 2020 and categoria_origem = 'Lei Aldir Blanc (LAB)'
    )

select empenhado
from lab
where coalesce(empenhado, 0) <= 0

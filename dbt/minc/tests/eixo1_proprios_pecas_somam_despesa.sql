-- As cinco peças da despesa de eixo1_proprios_ente_exercicio (proprio_fonte,
-- emenda, lab1_gasto, lpg_gasto e pnab_gasto) somam a despesa_total, em reais
-- nominais e de 2024. Se uma origem nova aparecer na gold-base do empenho, a
-- soma deixa de fechar e este teste acusa. Devolve as linhas que não fecham
-- (tolerância de um centavo, por arredondamento).
select cod_ibge, exercicio, despesa_total_nominal, despesa_total_real
from {{ ref("eixo1_proprios_ente_exercicio") }}
where
    abs(
        despesa_total_nominal - (
            proprio_fonte_nominal
            + emenda_nominal
            + lab1_gasto_nominal
            + lpg_gasto_nominal
            + pnab_gasto_nominal
        )
    )
    > 0.01
    or abs(
        despesa_total_real - (
            proprio_fonte_real
            + emenda_real
            + lab1_gasto_real
            + lpg_gasto_real
            + pnab_gasto_real
        )
    )
    > 0.01

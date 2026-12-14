-- Silver legislacao_estadual — cobertura.
-- As 27 UFs, com o que silver_normas tem de cada uma. Sem ela, a UF que não tem API
-- some da tabela sem deixar sinal, e a falta de dado passa por falta de norma.
with
    ufs as (
        select
            unnest(
                array[
                    'AC',
                    'AL',
                    'AM',
                    'AP',
                    'BA',
                    'CE',
                    'DF',
                    'ES',
                    'GO',
                    'MA',
                    'MG',
                    'MS',
                    'MT',
                    'PA',
                    'PB',
                    'PE',
                    'PI',
                    'PR',
                    'RJ',
                    'RN',
                    'RO',
                    'RR',
                    'RS',
                    'SC',
                    'SE',
                    'SP',
                    'TO'
                ]
            ) as uf
    )

select
    ufs.uf,
    count(normas.norma_id) > 0 as coberta,
    count(normas.norma_id) as normas,
    count(normas.norma_id) filter (where normas.tipo = 'Decreto') as decretos,
    min(normas.ano) as ano_inicial,
    max(normas.ano) as ano_final,
    max(normas.dt_ingest) as dt_ingest
from ufs
left join {{ ref("silver_normas") }} as normas on ufs.uf = normas.uf
group by ufs.uf

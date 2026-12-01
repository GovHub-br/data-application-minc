-- A macro data_iso converte AAAA-MM-DD em date e devolve NULL para o que não é
-- data de calendário, em vez de estourar o cast: mês 17, 30 de fevereiro, 29 de
-- fevereiro fora de ano bissexto e ano zero. Formato que não é ISO também vira
-- NULL; o dd/mm/aaaa é trabalho da data_texto.
with
    casos as (
        select *
        from
            (
                values
                    ('2019-03-17', '2019-03-17'::date),
                    (' 2019-03-17 ', '2019-03-17'::date),
                    ('2024-02-29', '2024-02-29'::date),
                    ('2019-17-03', null::date),
                    ('2019-02-30', null::date),
                    ('2023-02-29', null::date),
                    ('2019-04-31', null::date),
                    ('2019-03-00', null::date),
                    ('0000-01-01', null::date),
                    ('17/03/2019', null::date),
                    ('2019-3-17', null::date),
                    (null, null::date)
            ) as t(entrada, esperado)  -- noqa: LT01
    )

select *
from casos
where {{ data_iso("entrada") }} is distinct from esperado

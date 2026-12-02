-- A macro codigo_municipio_ibge completa o código de 6 dígitos com o
-- verificador do IBGE, respeita os nove municípios que fogem da regra e devolve
-- NULL para o resto. 2903201 é Barra (BA), com um produto de dois dígitos (9 x
-- 2); 2304400 é Fortaleza, com verificador 0; 3304557 é o Rio de Janeiro;
-- 2201919, Bom Princípio do Piauí, é uma das nove exceções; 430000 é o prefixo
-- das duas lagoas do RS, que não é de município nenhum.
with
    casos as (
        select *
        from
            (
                values
                    ('2903201', 2903201::bigint),
                    ('290320', 2903201::bigint),
                    (' 2903201 ', 2903201::bigint),
                    ('230440', 2304400::bigint),
                    ('330455', 3304557::bigint),
                    ('2201919', 2201919::bigint),
                    ('220191', 2201919::bigint),
                    ('430000', null::bigint),
                    ('a.a', null::bigint),
                    ('12345', null::bigint),
                    ('0903201', null::bigint),
                    ('29032011', null::bigint)
            ) as t(entrada, esperado)  -- noqa: LT01
    )

select *
from casos
where {{ codigo_municipio_ibge("entrada") }} is distinct from esperado

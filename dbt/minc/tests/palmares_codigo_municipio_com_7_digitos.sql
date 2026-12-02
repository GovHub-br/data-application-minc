-- O código IBGE da silver da Palmares sai com 7 dígitos (issue #213). Falha se
-- uma certidão tem um código no texto (6 dígitos ou mais em sequência) e a lista
-- saiu vazia, que é a extração perdendo o código, ou se algum código da lista
-- não tem 7 dígitos. Se o código existe e se é da UF da certidão, este teste não
-- confere: isso cruza com o cadastro do IBGE e é da intermediate.
select linha, codigo_do_ibge, cods_municipio_ibge
from {{ ref("silver_quilombos_certificados") }}
where
    (codigo_do_ibge ~ '[0-9]{6}' and cods_municipio_ibge is null)
    or exists (
        select 1
        from unnest(cods_municipio_ibge) as c(cod)  -- noqa: LT01
        where c.cod not between 1000000 and 9999999
    )

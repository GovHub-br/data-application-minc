-- A dimensão de município tem as 27 UFs, e cada uma tem uma capital só. Devolve a UF
-- que foge disso e, se faltar alguma, a contagem.
with
    por_uf as (
        select sigla_uf, count(*) filter (where capital) as capitais
        from {{ ref("int_ibge_ibge_sidra_siconfi") }}
        group by sigla_uf
    )

select sigla_uf, capitais as encontrado
from por_uf
where capitais <> 1
union all
select 'total de UFs' as sigla_uf, count(*) as encontrado
from por_uf
having count(*) <> 27

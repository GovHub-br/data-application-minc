{{ config(severity="warn") }}

-- Tipo de norma que caiu em Outros e parece ser dos que a silver_normas nomeia.
-- Cada assembleia escreve o tipo do seu jeito, e um nome novo ("Lei Promulgada"
-- foi um) vai para Outros sem erro, tirando a norma da contagem de leis. Uma linha
-- por UF e nome, com duas causas:
-- • sem_tipo: a origem não disse o tipo, ou o id dele não está na lista do SAPL;
-- • nome_novo: o nome fala em lei, decreto, resolução ou emenda.
-- A Lei Delegada fica em Outros de propósito.
with
    outros as (
        select uf, tipo_origem, {{ sem_acento("trim(tipo_origem)") }} as tipo_chave
        from {{ ref("silver_normas") }}
        where tipo = 'Outros'
    )

select
    uf,
    tipo_origem,
    case when tipo_origem is null then 'sem_tipo' else 'nome_novo' end as causa,
    count(*) as normas
from outros
where
    tipo_origem is null
    or (
        tipo_chave ~ '\m(lei|decreto|resolucao|emenda)'
        and tipo_chave not like 'lei delegada%'
    )
group by 1, 2, 3

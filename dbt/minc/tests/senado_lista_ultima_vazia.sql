{{ config(severity="warn") }}

-- Tipo e ano que já tiveram uma listagem com normas e cuja listagem mais recente
-- veio vazia. A silver_legislacao_lista fica com a mais recente, então as normas
-- desse tipo e ano sumiram dela: ou o Senado esvaziou a listagem, ou a API
-- devolveu uma resposta vazia por engano. Aviso, e não erro: a silver está
-- fazendo o que diz, e quem decide se relista o ano (Param anos da DAG) é uma
-- pessoa.
with
    listagens as (
        select
            tipo_listagem,
            ano,
            linhas,
            row_number() over (
                partition by tipo_listagem, ano
                order by buscado_em desc nulls last, arquivo desc
            ) as _ordem
        from {{ ref("silver_senado_arquivos") }}
        where entidade = 'legislacao_lista'
    )

select tipo_listagem, ano, max(linhas) as maior_listagem
from listagens
group by tipo_listagem, ano
having max(linhas) > 0 and max(case when _ordem = 1 then linhas end) = 0

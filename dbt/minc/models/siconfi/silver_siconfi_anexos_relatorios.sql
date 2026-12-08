-- Silver siconfi — siconfi_anexos_relatorios (/anexos-relatorios): o catálogo
-- dos anexos da DCA e do QDCC por esfera, uma linha por anexo, como a API
-- devolve.
-- Origem: bronze_siconfi_anexos_relatorios (tudo varchar), com a requisição e o
-- run de bronze_siconfi_paginas. No envelope o endpoint é 'anexos-relatorios',
-- com hífen.
--
-- Deduplica pela macro siconfi_tentativa_valida (ADR 0014): por request_hash,
-- a tentativa de fetched_at mais recente; dentro dela, uma linha por
-- (_pagina_id, _item). O resto é tipar. Nada é filtrado pelo conteúdo.
with
    -- As duas CTEs só são lidas dentro da macro, que o lint não expande.
    bronze_itens as (select * from {{ ref("bronze_siconfi_anexos_relatorios") }}),  -- noqa: ST03

    bronze_paginas as (select * from {{ ref("bronze_siconfi_paginas") }}),  -- noqa: ST03

    itens as (
        select *  -- noqa: AM04
        from
            {{
                siconfi_tentativa_valida(
                    "bronze_itens", "bronze_paginas", "anexos-relatorios"
                )
            }}
    )

select
    {{ bronze_texto("demonstrativo") }} as demonstrativo,
    {{ bronze_texto("esfera") }} as esfera,
    {{ bronze_texto("anexo") }} as anexo,
    _pagina_id,
    {{ bronze_inteiro("_item") }} as _item,
    request_hash,
    run_id,
    fetched_at
from itens

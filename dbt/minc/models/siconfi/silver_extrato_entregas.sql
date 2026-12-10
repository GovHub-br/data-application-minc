-- Silver siconfi — extrato_entregas (/extrato_entregas): o que cada ente
-- entregou ao SICONFI, uma linha por entrega (ente, exercício, período e
-- entregável), com a situação e a data dela.
-- Origem: bronze_extrato_entregas (um item da API por linha, tudo varchar), com
-- a requisição e o run de bronze_siconfi_paginas.
--
-- Não é tabela de controle da carga: é dado do SICONFI. Serve para saber se um
-- ente entregou a MSC ou o RREO de um mês antes de ler a ausência dele como
-- zero.
--
-- Deduplica pela macro siconfi_tentativa_valida (ADR 0014): por request_hash,
-- a tentativa de fetched_at mais recente; dentro dela, uma linha por
-- (_pagina_id, _item). O resto é tipar. Nada é filtrado pelo conteúdo.
with
    -- As duas CTEs só são lidas dentro da macro, que o lint não expande.
    bronze_itens as (select * from {{ ref("bronze_extrato_entregas") }}),  -- noqa: ST03

    bronze_paginas as (select * from {{ ref("bronze_siconfi_paginas") }}),  -- noqa: ST03

    itens as (
        select *  -- noqa: AM04
        from
            {{
                siconfi_tentativa_valida(
                    "bronze_itens", "bronze_paginas", "extrato_entregas"
                )
            }}
    )

select
    {{ bronze_inteiro("cod_ibge", "bigint") }} as cod_ibge,
    {{ bronze_texto("instituicao") }} as instituicao,
    {{ bronze_inteiro("populacao", "bigint") }} as populacao,
    {{ bronze_inteiro("exercicio") }} as exercicio,
    {{ bronze_texto("periodicidade") }} as periodicidade,
    {{ bronze_inteiro("periodo") }} as periodo,
    {{ bronze_texto("entregavel") }} as entregavel,
    {{ bronze_texto("tipo_relatorio") }} as tipo_relatorio,
    {{ bronze_texto("status_relatorio") }} as status_relatorio,
    {{ bronze_texto("forma_envio") }} as forma_envio,
    {{ bronze_timestamptz("data_status") }} as data_status,
    _pagina_id,
    {{ bronze_inteiro("_item") }} as _item,
    request_hash,
    run_id,
    fetched_at
from itens

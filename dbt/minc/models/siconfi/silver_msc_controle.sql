{{ config(materialized="table") }}
-- table, e não a view da pasta: a dedup da macro usa janela, então cada leitura
-- ordenaria a bronze inteira (247 s a de controle, 110 s a patrimonial, como view).
-- Como table, a dedup roda uma vez por dbt run. A msc_orcamentaria segue na #199.
-- Silver siconfi — msc_controle (/msc_controle): Matriz de Saldos Contábeis, classes
-- de controle (7 e 8). Uma linha por item da MSC como a API devolve: ente, mês, matriz,
-- conta contábil e as informações complementares, com o valor e a natureza do
-- saldo (D/C).
-- Origem: bronze_msc_controle (um item da API por linha, tudo varchar), com a
-- requisição e o run de bronze_siconfi_paginas.
--
-- Os códigos (conta, poder e órgão, fonte, complemento e os demais) ficam como
-- texto, como a API manda: o zero à esquerda é parte do código. Só entram as
-- colunas que a bronze tem: a API não manda as informações complementares que
-- não valem para estas classes.
--
-- Deduplica pela macro siconfi_tentativa_valida (ADR 0014): por request_hash,
-- a tentativa de fetched_at mais recente; dentro dela, uma linha por
-- (_pagina_id, _item). O resto é tipar. Nada é filtrado pelo conteúdo.
with
    -- As duas CTEs só são lidas dentro da macro, que o lint não expande.
    bronze_itens as (select * from {{ ref("bronze_msc_controle") }}),  -- noqa: ST03

    bronze_paginas as (select * from {{ ref("bronze_siconfi_paginas") }}),  -- noqa: ST03

    itens as (
        select *  -- noqa: AM04
        from
            {{
                siconfi_tentativa_valida(
                    "bronze_itens", "bronze_paginas", "msc_controle"
                )
            }}
    )

select
    {{ bronze_inteiro("cod_ibge", "bigint") }} as cod_ibge,
    {{ bronze_inteiro("exercicio") }} as exercicio,
    {{ bronze_inteiro("mes_referencia") }} as mes_referencia,
    {{ bronze_timestamp("data_referencia") }}::date as data_referencia,
    {{ bronze_texto("tipo_matriz") }} as tipo_matriz,
    {{ bronze_inteiro("classe_conta") }} as classe_conta,
    {{ bronze_texto("tipo_valor") }} as tipo_valor,
    {{ bronze_texto("conta_contabil") }} as conta_contabil,
    {{ bronze_texto("natureza_conta") }} as natureza_conta,
    {{ bronze_texto("poder_orgao") }} as poder_orgao,
    {{ bronze_texto("funcao") }} as funcao,
    {{ bronze_texto("subfuncao") }} as subfuncao,
    {{ bronze_texto("educacao_saude") }} as educacao_saude,
    {{ bronze_texto("natureza_despesa") }} as natureza_despesa,
    {{ bronze_inteiro("ano_fonte_recursos") }} as ano_fonte_recursos,
    {{ bronze_texto("fonte_recursos") }} as fonte_recursos,
    {{ bronze_texto("complemento_fonte") }} as complemento_fonte,
    {{ bronze_inteiro("ano_inscricao") }} as ano_inscricao,
    {{ bronze_inteiro("entrada_msc", "bigint") }} as entrada_msc,
    {{ bronze_numerico_cientifico("valor") }} as valor,
    _pagina_id,
    {{ bronze_inteiro("_item") }} as _item,
    request_hash,
    run_id,
    fetched_at
from itens

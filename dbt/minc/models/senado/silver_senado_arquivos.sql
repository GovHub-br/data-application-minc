{{ config(materialized="table") }}

-- Silver senado — arquivos: o registro do que a senado_legislacao_dag carregou na
-- bronze, um arquivo do raw por linha, tipado.
-- Origem: bronze_senado_arquivos, cópia fiel de senado.arquivos (toda coluna
-- varchar, gravada pelo Trino).
--
-- É daqui que as outras silvers do senado tiram qual arquivo vale: a listagem mais
-- recente de cada tipo e ano (silver_legislacao_lista) e o detalhe mais recente de
-- cada norma (silver_legislacao_detalhe). O registro só entra depois das linhas do
-- arquivo, então arquivo registrado é arquivo carregado inteiro.
--
-- A partição vem da key do raw, como a DAG a lê (senado_legislacao.particao):
-- raw/senado/legislacao_lista/ano=AAAA/tipo=XXX/<run>.json e
-- raw/senado/legislacao_detalhe/ano=AAAA/id=<id>/<run>.json. No detalhe, o tipo
-- da listagem de onde o id veio está na requisição.
--
-- O mesmo arquivo registrado duas vezes não acontece pela DAG (a carga pula o que
-- já está registrado), mas, se acontecer, fica o registro mais recente.
--
-- Tipos medidos em 07/12/2026: inteiros só dígitos, datas no isoformat do Python
-- (com fuso) e requisição e resposta sempre JSON.
with
    bronze as (select * from {{ ref("bronze_senado_arquivos") }}),

    tipado as (
        select
            {{ texto_limpo("arquivo") }} as arquivo,
            {{ texto_limpo("entidade") }} as entidade,
            {{ bronze_inteiro("substring(arquivo from '/ano=([0-9]{4})/')") }} as ano,
            coalesce(
                substring(arquivo from '/tipo=([^/]+)/'), requisicao::jsonb ->> 'tipo'
            ) as tipo_listagem,
            {{ bronze_inteiro("substring(arquivo from '/id=([0-9]+)/')", "bigint") }}
            as norma_id,
            {{ bronze_inteiro("partes") }} as partes,
            {{ bronze_inteiro("itens_na_origem") }} as itens_na_origem,
            {{ bronze_inteiro("linhas") }} as linhas,
            {{ bronze_inteiro("linhas_secoes") }} as linhas_secoes,
            requisicao::jsonb as requisicao,
            {{ bronze_inteiro("status_http") }} as status_http,
            {{ bronze_timestamptz("buscado_em") }} as buscado_em,
            {{ texto_limpo("run_id") }} as run_id,
            resposta_sem_documentos::jsonb as resposta_sem_documentos,
            {{ texto_limpo("carga_run_id") }} as carga_run_id,
            {{ bronze_timestamptz("carregado_em") }} as carregado_em
        from bronze
    ),

    unico as (
        select
            *,
            row_number() over (
                partition by arquivo
                order by carregado_em desc nulls last, carga_run_id desc
            ) as _repeticao
        from tipado
    )

select
    arquivo,
    entidade,
    ano,
    tipo_listagem,
    norma_id,
    partes,
    itens_na_origem,
    linhas,
    linhas_secoes,
    requisicao,
    status_http,
    buscado_em,
    run_id,
    resposta_sem_documentos,
    carga_run_id,
    carregado_em
from unico
where _repeticao = 1

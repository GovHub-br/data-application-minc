-- Silver iphan — indl_projeto_de_identificacao.
-- Origem: bronze_indl_projeto_de_identificacao, cópia fiel de
-- seeds.iphan_indl_projeto_de_identificacao, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (25 itens): número só quando 100% dos valores preenchidos são inteiros,
-- data só quando são dd/mm/aaaa, e campo de múltipla escolha como text[]. Campo
-- que entrar no formulário depois não aparece aqui até a silver ser refeita.
--
-- Ficam fora os campos do WordPress que não são dado do item (o HTML do documento,
-- miniatura, comentários, links de exportação, a paginação da carga) e o nome do
-- usuário que cadastrou. O título e a descrição do item já são campos do formulário.
-- A carga substitui a coleção inteira a cada run, então não há repetição a
-- deduplicar: o id do item é único (teste no schema.yml).
-- O CTE é materialized: sem isso o Postgres converte o JSON do formulário de novo a
-- cada campo, e a view fica lenta.
with
    bronze as materialized(  -- noqa: LT01 (o sqlfmt tira o espaço)
        select *, metadata::jsonb as formulario
        from {{ ref("bronze_indl_projeto_de_identificacao") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-15") }} as titulo,
    {{ tainacan_lista("uf-do-projeto") }} as uf_do_projeto,
    {{ tainacan_lista("relacionamento") }} as relacionamento,
    {{ tainacan_texto("status-do-processo-2") }} as status_do_processo,
    {{ tainacan_data("data-de-inicio-2") }} as data_de_inicio,
    {{ tainacan_data("data-de-finalizacao-2") }} as data_de_finalizacao,
    {{ tainacan_texto("observacoes-do-inventario-2") }} as observacoes_do_inventario,
    {{ tainacan_texto("pendencias-2") }} as pendencias,
    {{ tainacan_lista("equipe-responsavel-3") }} as equipe_responsavel,
    {{ tainacan_texto("status-de-lingua") }} as status_de_lingua,
    {{ tainacan_lista("processo-sei") }} as processo_sei,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

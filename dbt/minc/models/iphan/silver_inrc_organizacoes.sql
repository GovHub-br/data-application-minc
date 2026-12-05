-- Silver iphan — inrc_organizacoes.
-- Origem: bronze_inrc_organizacoes, cópia fiel de seeds.iphan_inrc_organizacoes, que a
-- tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (78 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        select *, metadata::jsonb as formulario from {{ ref("bronze_inrc_organizacoes") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("description-14") }} as description,
    {{ tainacan_texto("title-14") }} as title,
    {{ tainacan_lista("categorizacao-da-atuacao-2") }} as categorizacao_da_atuacao,
    {{ tainacan_texto("formalizacao") }} as formalizacao,
    {{ tainacan_texto("13-site-da-instituicao") }} as site_da_instituicao,
    {{ tainacan_lista("projeto-vinculado") }} as projeto_vinculado,
    {{ tainacan_texto("imagens-sons-e-videos-3") }} as imagens_sons_e_videos,
    {{ tainacan_texto("bibliografia-9") }} as bibliografia,
    {{ tainacan_texto("documentos-10") }} as documentos,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

-- Silver iphan — bcr_documentos_do_process.
-- Origem: bronze_bcr_documentos_do_process, cópia fiel de
-- seeds.iphan_bcr_documentos_do_process, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (1010 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_bcr_documentos_do_process") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-26") }} as titulo,
    {{ tainacan_texto("descricao-26") }} as descricao,
    {{ tainacan_lista("autor-2") }} as autor,
    {{ tainacan_lista("bem-cultural-registrado-relacionado") }}
    as bem_cultural_registrado_relacionado,
    {{ tainacan_texto("idioma-3") }} as idioma,
    {{ tainacan_lista("assuntos-palavra-chave") }} as assuntos_palavra_chave,
    {{ tainacan_lista("autor-4") }} as autor_4,
    {{ tainacan_texto("fonte-4") }} as fonte,
    {{ tainacan_texto("idioma-4") }} as idioma_4,
    {{ tainacan_texto("tipo-de-documento-3") }} as tipo_de_documento,
    {{ tainacan_lista("data-8") }} as data,
    {{ tainacan_lista("outros-colaboradores-3") }} as outros_colaboradores,
    {{ tainacan_texto("categoria-do-material") }} as categoria_do_material,
    {{ tainacan_texto("descricao-47") }} as descricao_47,
    {{ tainacan_lista("categoria-de-documento") }} as categoria_de_documento,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

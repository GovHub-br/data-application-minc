-- Silver iphan — bcr_grupos_detentores.
-- Origem: bronze_bcr_grupos_detentores, cópia fiel de
-- seeds.iphan_bcr_grupos_detentores, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (359 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_bcr_grupos_detentores") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-39") }} as titulo,
    {{ tainacan_texto("descricao-40") }} as descricao,
    {{ tainacan_texto("perfil-institucional-do-grupo") }}
    as perfil_institucional_do_grupo,
    {{ tainacan_lista("bens-culturais-relacionados-2") }} as bens_culturais_relacionados,
    {{ tainacan_lista("localizacao-2") }} as localizacao,
    {{ tainacan_texto("possui-fins-lucrativos") }} as possui_fins_lucrativos,
    {{ tainacan_texto("imagens-sons-e-videos-4") }} as imagens_sons_e_videos,
    {{ tainacan_texto("bibliografia-12") }} as bibliografia,
    {{ tainacan_texto("documentos-12") }} as documentos,
    {{ tainacan_lista("sites-redes-sociais-e-demais-plataformas-digitais-oficiais") }}
    as sites_redes_sociais_e_demais_plataformas_digitais_oficiais,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

-- Silver iphan — indl_documentos.
-- Origem: bronze_indl_documentos, cópia fiel de seeds.iphan_indl_documentos, que a
-- tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (85 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        select *, metadata::jsonb as formulario from {{ ref("bronze_indl_documentos") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo") }} as titulo,
    {{ tainacan_texto("descricao") }} as descricao,
    {{ tainacan_texto("nome-origina-2") }} as nome_origina,
    {{ tainacan_texto("contribuidor-2") }} as contribuidor,
    {{ tainacan_texto("agentes-do-patrimoni-2") }} as agentes_do_patrimoni,
    {{ tainacan_texto("autor-2") }} as autor,
    {{ tainacan_texto("editor-2") }} as editor,
    {{ tainacan_texto("identificador-2") }} as identificador,
    {{ tainacan_texto("abrangencia-cobertura-2") }} as abrangencia_cobertura,
    {{ tainacan_texto("fonte-2") }} as fonte,
    {{ tainacan_texto("idioma-2") }} as idioma,
    {{ tainacan_texto("data-2") }} as data,
    {{ tainacan_lista("assunto-palavras-chave-3") }} as assunto_palavras_chave,
    {{ tainacan_texto("assunto-palavras-chave-sugeridos") }}
    as assunto_palavras_chave_sugeridos,
    {{ tainacan_lista("projeto-de-identificacao-4") }} as projeto_de_identificacao,
    {{ tainacan_texto("tipo-de-recurso") }} as tipo_de_recurso,
    {{ tainacan_texto("caracteristicas-extras-exclusivas-do-documento") }}
    as caracteristicas_extras_exclusivas_do_documento,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

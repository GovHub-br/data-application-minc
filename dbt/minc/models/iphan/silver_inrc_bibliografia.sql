-- Silver iphan — inrc_bibliografia.
-- Origem: bronze_inrc_bibliografia, cópia fiel de seeds.iphan_inrc_bibliografia, que a
-- tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (455 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        select *, metadata::jsonb as formulario from {{ ref("bronze_inrc_bibliografia") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("description-10") }} as description,
    {{ tainacan_texto("title-10") }} as title,
    {{ tainacan_texto("localidade-relacionada") }} as localidade_relacionada,
    {{ tainacan_texto("bem-cultural-relacionado") }} as bem_cultural_relacionado,
    {{ tainacan_texto("onde-encontrar") }} as onde_encontrar,
    {{ tainacan_lista("tipo-3") }} as tipo,
    {{ tainacan_texto("referencia") }} as referencia,
    {{ tainacan_lista("projetos-relacionados-11") }} as projetos_relacionados,
    {{ tainacan_lista("6-assunto") }} as assunto,
    {{ tainacan_texto("documento") }} as documento,
    {{ tainacan_lista("autores-10") }} as autores,
    {{ tainacan_texto("instituicao-publicadora") }} as instituicao_publicadora,
    {{ tainacan_lista("idioma-2") }} as idioma,
    {{ tainacan_texto("vinculo-da-referencia") }} as vinculo_da_referencia,
    {{ tainacan_lista("tipo-de-documento") }} as tipo_de_documento,
    {{ tainacan_inteiro("ano-de-publicacao-12") }} as ano_de_publicacao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

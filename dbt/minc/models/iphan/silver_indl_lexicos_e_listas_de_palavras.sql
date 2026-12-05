-- Silver iphan — indl_lexicos_e_listas_de_palavras.
-- Origem: bronze_indl_lexicos_e_listas_de_palavras, cópia fiel de
-- seeds.iphan_indl_lexicos_e_listas_de_palavras, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (45 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_indl_lexicos_e_listas_de_palavras") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-27") }} as titulo,
    {{ tainacan_texto("descricao-27") }} as descricao,
    {{ tainacan_texto("lingua-de-referencia") }} as lingua_de_referencia,
    {{ tainacan_texto("projeto-de-identificacao-7") }} as projeto_de_identificacao,
    {{ tainacan_texto("tipo-de-lista") }} as tipo_de_lista,
    {{ tainacan_lista("modalidade-de-registro") }} as modalidade_de_registro,
    {{ tainacan_inteiro("quantidade-de-entradas-lexicais") }}
    as quantidade_de_entradas_lexicais,
    {{ tainacan_lista("tema-lexical") }} as tema_lexical,
    {{ tainacan_lista("idioma-de-traducao") }} as idioma_de_traducao,
    {{ tainacan_lista("autores-2") }} as autores,
    {{ tainacan_lista("colaboradores") }} as colaboradores,
    {{ tainacan_lista("informantes") }} as informantes,
    {{ tainacan_texto("data-de-producao-2") }} as data_de_producao,
    {{ tainacan_lista("localidade-de-registro") }} as localidade_de_registro,
    {{ tainacan_texto("tronco-linguistico") }} as tronco_linguistico,
    {{ tainacan_texto("familia-linguistica-2") }} as familia_linguistica,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

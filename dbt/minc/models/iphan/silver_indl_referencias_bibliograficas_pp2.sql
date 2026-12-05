-- Silver iphan — indl_referencias_bibliograficas_pp2.
-- Origem: bronze_indl_referencias_bibliograficas_pp2, cópia fiel de
-- seeds.iphan_indl_referencias_bibliograficas_pp2, que a tainacan_dag grava a
-- partir da API do Tainacan, um item publicado por linha, com o formulário inteiro
-- em JSON na coluna metadata. Esta camada abre o formulário: um campo por coluna,
-- pelas macros tainacan_* (macros/tainacan.sql), na ordem do formulário.
--
-- Os campos e os tipos vêm do formulário medido no dado em 05/12/2026
-- (623 itens): número só quando 100% dos valores preenchidos são inteiros,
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
        from {{ ref("bronze_indl_referencias_bibliograficas_pp2") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("titulo-9") }} as titulo,
    {{ tainacan_texto("descricao-9") }} as descricao,
    {{ tainacan_lista("autores") }} as autores,
    {{ tainacan_texto("titulo-da-publicacao-periodica") }}
    as titulo_da_publicacao_periodica,
    {{ tainacan_texto("nome-do-evento") }} as nome_do_evento,
    {{ tainacan_texto("subtitulo") }} as subtitulo,
    {{ tainacan_lista("editora") }} as editora,
    {{ tainacan_lista("cidade-publicacao-ou-evento") }} as cidade_publicacao_ou_evento,
    {{ tainacan_texto("ano-de-publicacao") }} as ano_de_publicacao,
    {{ tainacan_texto("endereco-eletronico-doi-ou-link") }}
    as endereco_eletronico_doi_ou_link,
    {{ tainacan_texto("lista-de-selecao-2") }} as lista_de_selecao,
    {{ tainacan_lista("assunto-da-publicacao") }} as assunto_da_publicacao,
    {{ tainacan_lista("o-material-esta-na-lingua-ou-sobre-a-lingua") }}
    as o_material_esta_na_lingua_ou_sobre_a_lingua,
    {{ tainacan_lista("organizadores") }} as organizadores,
    {{ tainacan_lista("instituicoes-responsaveis") }} as instituicoes_responsaveis,
    {{ tainacan_texto("titulo-alternativo") }} as titulo_alternativo,
    {{ tainacan_lista("colecao-serie") }} as colecao_serie,
    {{ tainacan_texto("isbn") }} as isbn,
    {{ tainacan_texto("licenca-de-uso") }} as licenca_de_uso,
    {{ tainacan_lista("assuntos-sugeridos") }} as assuntos_sugeridos,
    {{ tainacan_lista("projeto-de-identificacao-8") }} as projeto_de_identificacao,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze

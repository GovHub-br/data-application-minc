-- Silver iphan — indl_avaliacao_da_vitalidade_linguistica_revitalizacao.
-- Origem: bronze_indl_avaliacao_da_vitalidade_linguistica_revitalizacao, cópia fiel de
-- seeds.iphan_indl_avaliacao_da_vitalidade_linguistica_revitalizacao, que a
-- tainacan_dag grava a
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
        from {{ ref("bronze_indl_avaliacao_da_vitalidade_linguistica_revitalizacao") }}
    )

select
    {{ bronze_inteiro("id", "bigint") }} as item_id,
    {{ bronze_inteiro("collection_id", "bigint") }} as colecao_id,
    {{ texto_limpo("slug") }} as slug,
    {{ texto_limpo("url") }} as url,
    {{ texto_limpo("status") }} as status,
    {{ tainacan_data_item("creation_date") }} as criado_em,
    {{ tainacan_data_item("modification_date") }} as modificado_em,
    {{ tainacan_texto("title-8") }} as title,
    {{ tainacan_lista("composto-3") }} as composto,
    {{ tainacan_lista("1-2-propostas-da-comunidade-para-a-salvaguarda-da-lingua") }}
    as propostas_da_comunidade_para_a_salvaguarda_da_lingua,
    {{ tainacan_texto("projeto-6") }} as projeto,
    {{ tainacan_texto("taxonomia") }} as taxonomia,
    {{ tainacan_texto("texto-longo-5") }} as texto_longo,
    {{
        tainacan_lista(
            "anexar-midias-fazer-upload-de-midias-relacionadas-ao-uso-da-lingua-2"
        )
    }} as anexar_midias_fazer_upload_de_midias_relacionadas_ao_uso_da_lin,
    {{
        tainacan_texto(
            "anexar-documentos-fazer-upload-de-documentos-relacionadas-ao-uso-da-lingua"
        )
    }} as anexar_documentos_fazer_upload_de_documentos_relacionadas_ao_us,
    {{ tainacan_texto("relacionamento-6") }} as relacionamento,
    {{ tainacan_lista("lingua-do-inventario-5") }} as lingua_do_inventario,
    {{ tainacan_texto("identificacao-da-pesquisa-4") }} as identificacao_da_pesquisa,
    {{ tainacan_texto("caracterizacao-territorial-4") }} as caracterizacao_territorial,
    {{ tainacan_texto("identificacao-e-caracterizacao-da-lingua-referencia-5") }}
    as identificacao_e_caracterizacao_da_lingua_referencia,
    {{ tainacan_texto("diagnostico-sociolinguistico-5") }}
    as diagnostico_sociolinguistico,
    {{ tainacan_texto("comunidade-linguistica-4") }} as comunidade_linguistica,
    {{ bronze_timestamptz("dt_ingest") }} as dt_ingest
from bronze
